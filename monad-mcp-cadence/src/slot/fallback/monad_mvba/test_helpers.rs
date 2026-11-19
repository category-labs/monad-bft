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

//! A four-validator cluster (f = 1) built on the stub environment
//!
//! Certificates here are aggregated the same way production does it -- through
//! [`VotePool`] and [`ViewCollectors`] -- over a signature scheme that does
//! no real cryptography. The tests therefore exercise the quorum arithmetic
//! and the signing domains, not the primitives underneath

use std::sync::Arc;

pub(super) use super::super::super::super::test_utils::dummy_index;
use super::{
    super::{
        super::{
            super::{
                message::{Outbound, SlotRecipients},
                types::ValidatorIndex,
            },
            fast::{CertifiedEntry, EnterFallbackCert, EnterFallbackVote, Entry, FallbackEntry},
            types::{
                HeaderAuth, IsVote, Lane, Lanes, NodeId, ProposalId, ProposalScope, Slot, StrongQc,
                TimestampDelta, ValidatorData, VoteMsg, VotePool, WeakQc,
            },
        },
        FallbackView, IdOf, MVBAOutput, Metablock, Mvba, MvbaEntries, MvbaScope, Votable,
    },
    FallbackCommitQc, MvbaContext, ValidationContext,
    block_store::{BlockRequestMsg, BlockResponseMsg},
    messages::{FallbackCommitVote, PrepareVote},
};
use crate::env::stub::{EncodingScheme, MerkleHash, MerkleRoot, ProposalHeader};

/// The pid of a header whose root spells out `n`, so distinct seeds give distinct pids
fn pid(n: u64) -> ProposalId {
    use crate::spec::ProposalHeader as _;

    let mut hash = [0u8; 20];
    hash[..8].copy_from_slice(&n.to_le_bytes());
    let header = ProposalHeader {
        root: MerkleRoot(MerkleHash(hash)),
        scheme: EncodingScheme::dummy(SLOT),
    };
    header.pid()
}

// The `V = Metablock` instantiation the existing suite runs on; the toy-value
// test in `tests` is what pins genericity
pub(super) type MonadMvba = super::MonadMvba<Metablock>;
pub(super) type Message = super::messages::MvbaMessage<Metablock>;
pub(super) type PrePrepareMsg = super::messages::PrePrepareMsg<Metablock>;
pub(super) type TimeoutMsg = super::messages::TimeoutMsg<<Metablock as Votable>::Entries>;
pub(super) type TimeoutVote = super::messages::TimeoutVote<<Metablock as Votable>::Entries>;
pub(super) type PrepareQc = super::certificates::PrepareQc<<Metablock as Votable>::Entries>;
pub(crate) type TimeoutCertificate =
    super::certificates::TimeoutCertificate<<Metablock as Votable>::Entries>;
pub(super) type ViewCollectors = super::collectors::ViewCollectors<Metablock>;
pub(super) type TimerEvent = super::TimerEvent<Metablock>;

pub(super) const NUM_NODES: u64 = 4;
pub(crate) const NUM_LANES: usize = 2;
pub(crate) const SLOT: Slot = Slot(0);
pub(crate) const DELTA: TimestampDelta = TimestampDelta::from_millis(10);

pub(super) type Output = MVBAOutput<Message, TimerEvent>;

pub(crate) fn view(v: u64) -> FallbackView {
    FallbackView(v)
}

pub(crate) fn nodes() -> Vec<NodeId> {
    (0..NUM_NODES).map(NodeId::dummy).collect()
}

/// Three of four validators: a supermajority, since every validator has stake
/// one
pub(crate) fn quorum() -> Vec<NodeId> {
    nodes()[..3].to_vec()
}

pub(crate) fn validator_data() -> Arc<ValidatorData> {
    Arc::new(ValidatorData::dummy(NUM_NODES))
}

/// The same round-robin the implementation uses, restated so the tests do not
/// take their expectations from the code under test
pub(crate) fn leader_of(v: FallbackView) -> NodeId {
    let index = (SLOT.get() + v.get()) % NUM_NODES;
    nodes()[index as usize]
}

pub(super) fn mvba(node: NodeId, validator_data: &Arc<ValidatorData>) -> MonadMvba {
    MonadMvba::new(
        MvbaContext {
            id: SLOT,
            self_index: dummy_index(node),
            key: Arc::new(node.keypair()),
            validator_data: validator_data.clone(),
            delta: DELTA,
        },
        ValidationContext {
            slot: SLOT,
            num_lanes: NUM_LANES,
            validator_data: validator_data.clone(),
            header_auth: Arc::new(HeaderAuth::new(|_| false)),
        },
    )
}

/// A valid metablock whose entries are determined by `seed`, so two seeds give
/// two metablocks that cannot be confused for one another
pub(crate) fn metablock(seed: u64, validator_data: &Arc<ValidatorData>) -> Metablock {
    Metablock::new(Lanes::new(NUM_LANES, |j| {
        let entry = Entry::Positive(pid(seed * 100 + usize::from(j) as u64));
        let fast_qc = strong_qc(
            ProposalScope::new(SLOT, j),
            entry,
            &quorum(),
            validator_data,
        );
        CertifiedEntry::FastQc(fast_qc)
    }))
}

/// Valid but *not* a fast metablock: its first entry rests on a fallback
/// quorum. `entries()` matches [`metablock`] on the same seed, so the two
/// differ only in their evidence
pub(crate) fn mixed_evidence_metablock(
    seed: u64,
    validator_data: &Arc<ValidatorData>,
) -> Metablock {
    Metablock::new(Lanes::new(NUM_LANES, |j| {
        let entry = Entry::Positive(pid(seed * 100 + usize::from(j) as u64));
        if j == Lane::new_unchecked(0) {
            let qc = weak_qc(
                ProposalScope::new(SLOT, j),
                FallbackEntry(entry),
                &quorum(),
                validator_data,
            );
            CertifiedEntry::FallbackQc(qc)
        } else {
            CertifiedEntry::FastQc(strong_qc(
                ProposalScope::new(SLOT, j),
                entry,
                &quorum(),
                validator_data,
            ))
        }
    }))
}

/// A genuine fallback certificate for this slot
pub(crate) fn enter_fallback_cert(validator_data: &Arc<ValidatorData>) -> EnterFallbackCert {
    strong_qc(SLOT, EnterFallbackVote, &quorum(), validator_data)
}

/// Aggregate a genuine supermajority certificate over `vote`
pub(crate) fn strong_qc<V: IsVote>(
    scope: V::Scope,
    vote: V,
    signers: &[NodeId],
    validator_data: &Arc<ValidatorData>,
) -> StrongQc<V> {
    let mut pool = VotePool::new(scope.clone(), validator_data.clone());
    for node in signers {
        let msg = VoteMsg::new_signed(scope.clone(), vote.clone(), &node.keypair());
        pool.add_vote(dummy_index(node), msg);
    }

    pool.tally()
        .strong_qc()
        .expect("the signers hold a supermajority of stake")
}

/// Aggregate a genuine `f+1` certificate over `vote`
pub(super) fn weak_qc<V: IsVote>(
    scope: V::Scope,
    vote: V,
    signers: &[NodeId],
    validator_data: &Arc<ValidatorData>,
) -> WeakQc<V> {
    let mut pool = VotePool::new(scope.clone(), validator_data.clone());
    for node in signers {
        let msg = VoteMsg::new_signed(scope.clone(), vote.clone(), &node.keypair());
        pool.add_vote(dummy_index(node), msg);
    }

    let mut qcs = pool.tally().weak_qcs().into_iter();
    match (qcs.next(), qcs.next()) {
        (Some(qc), None) => qc,
        (None, _) => panic!("the signers hold more than an honest threshold of stake"),
        (Some(_), Some(_)) => panic!("the signers all voted the same way"),
    }
}

pub(crate) fn prepare_qc(
    v: FallbackView,
    entries: &Lanes<Entry>,
    validator_data: &Arc<ValidatorData>,
) -> PrepareQc {
    prepare_qc_in(SLOT, v, entries, validator_data)
}

/// [`prepare_qc`] for a slot other than the one under test
pub(crate) fn prepare_qc_in(
    slot: Slot,
    v: FallbackView,
    entries: &Lanes<Entry>,
    validator_data: &Arc<ValidatorData>,
) -> PrepareQc {
    strong_qc(
        MvbaScope::new(slot, v),
        PrepareVote(entries.clone()),
        &quorum(),
        validator_data,
    )
}

/// A pre-prepare as an honest leader would send it, justified by whichever arm
/// the view it is for admits
pub(super) fn pre_prepare(
    v: FallbackView,
    block: &Metablock,
    justification: Option<TimeoutCertificate>,
) -> (NodeId, Message) {
    if v == view(1) {
        pre_prepare_justified(v, block, None)
    } else {
        let tc = justification.expect("a view above 1 is justified by a timeout certificate");
        pre_prepare_justified(v, block, Some(tc))
    }
}

pub(super) fn pre_prepare_justified(
    v: FallbackView,
    block: &Metablock,
    tc: Option<TimeoutCertificate>,
) -> (NodeId, Message) {
    let leader = leader_of(v);
    let msg = PrePrepareMsg::new_signed(SLOT, v, block.clone(), tc, &leader.keypair());

    (leader, Message::PrePrepare(msg))
}

/// `message` as a peer receives it, None if it does not decode
pub(super) fn delivered(message: Message) -> Option<Message> {
    alloy_rlp::decode_exact::<Message>(alloy_rlp::encode(&message)).ok()
}

/// A timeout certificate for `v`, aggregated from timeouts carrying
/// `high_prep_qc`. No block travels with it
pub(crate) fn timeout_certificate(
    v: FallbackView,
    high_prep_qc: Option<PrepareQc>,
    validator_data: &Arc<ValidatorData>,
) -> TimeoutCertificate {
    timeout_certificate_in(SLOT, v, high_prep_qc, validator_data)
}

/// [`timeout_certificate`] for a slot other than the one under test
pub(crate) fn timeout_certificate_in(
    slot: Slot,
    v: FallbackView,
    high_prep_qc: Option<PrepareQc>,
    validator_data: &Arc<ValidatorData>,
) -> TimeoutCertificate {
    let mut collectors = ViewCollectors::new(slot, v, validator_data);
    for node in quorum() {
        collectors.store_timeout(
            dummy_index(node),
            TimeoutMsg::new_signed(slot, v, high_prep_qc.clone(), &node.keypair()),
        );
    }

    collectors
        .try_form_tc()
        .expect("a supermajority of timeouts forms a certificate")
}

pub(super) fn feed_prepare_votes(
    instance: &mut MonadMvba,
    v: FallbackView,
    entries: &Lanes<Entry>,
    signers: &[NodeId],
) {
    for node in signers {
        let msg = VoteMsg::new_signed(
            MvbaScope::new(SLOT, v),
            PrepareVote(entries.clone()),
            &node.keypair(),
        );
        instance.handle_message(dummy_index(node), Message::Prepare(msg));
    }
}

/// Commit votes range over entries alone; feeding them hands the receiver no
/// block
pub(super) fn feed_commit_votes(
    instance: &mut MonadMvba,
    v: FallbackView,
    block: &Metablock,
    signers: &[NodeId],
) {
    for node in signers {
        let msg = VoteMsg::new_signed(
            MvbaScope::new(SLOT, v),
            FallbackCommitVote(block.entries()),
            &node.keypair(),
        );
        instance.handle_message(dummy_index(node), Message::Commit(msg));
    }
}

/// A commit certificate over the entries of `block`, as the wire message
/// carries it: the certificate alone
pub(crate) fn commit_qc_message(
    v: FallbackView,
    block: &Metablock,
    validator_data: &Arc<ValidatorData>,
) -> Message {
    let qc = strong_qc(
        MvbaScope::new(SLOT, v),
        FallbackCommitVote(block.entries()),
        &quorum(),
        validator_data,
    );

    Message::CommitQc(qc)
}

/// A commit certificate over `entries` in instance `id`, of either kind
pub(crate) fn commit_qc_in<E: MvbaEntries>(
    id: IdOf<E>,
    v: FallbackView,
    entries: E,
    signers: &[NodeId],
    validator_data: &Arc<ValidatorData>,
) -> FallbackCommitQc<E> {
    strong_qc(
        MvbaScope::new(id, v),
        FallbackCommitVote(entries),
        signers,
        validator_data,
    )
}

pub(super) fn feed_timeouts(
    instance: &mut MonadMvba,
    v: FallbackView,
    high_prep_qc: Option<PrepareQc>,
    signers: &[NodeId],
) {
    for node in signers {
        let msg = TimeoutMsg::new_signed(SLOT, v, high_prep_qc.clone(), &node.keypair());
        instance.handle_message(dummy_index(node), Message::Timeout(msg));
    }
}

/// A block response as it arrives on the wire, carrying `block` verbatim
pub(super) fn block_response(block: Metablock) -> Message {
    block_response_in(SLOT, block)
}

/// [`block_response`] for a slot other than the one under test
pub(super) fn block_response_in(slot: Slot, block: Metablock) -> Message {
    Message::BlockResponse(BlockResponseMsg { id: slot, block })
}

pub(super) fn block_request(entries: &Lanes<Entry>) -> Message {
    block_request_in(SLOT, entries)
}

/// [`block_request`] for a slot other than the one under test
pub(super) fn block_request_in(slot: Slot, entries: &Lanes<Entry>) -> Message {
    Message::BlockRequest(BlockRequestMsg {
        id: slot,
        entries: entries.clone(),
    })
}

pub(super) fn drain(instance: &mut MonadMvba) -> Vec<Output> {
    std::iter::from_fn(|| instance.poll()).collect()
}

pub(super) fn broadcasts(outputs: &[Output]) -> Vec<&Message> {
    outputs
        .iter()
        .filter_map(|output| match output {
            MVBAOutput::Send(Outbound {
                to: SlotRecipients::Broadcast,
                message,
                ..
            }) => Some(message),
            _ => None,
        })
        .collect()
}

pub(super) fn unicasts(outputs: &[Output]) -> Vec<(ValidatorIndex, &Message)> {
    outputs
        .iter()
        .filter_map(|output| match output {
            MVBAOutput::Send(Outbound {
                to: SlotRecipients::Unicast(to),
                message,
                ..
            }) => Some((*to, message)),
            _ => None,
        })
        .collect()
}

pub(super) fn scheduled_timers(outputs: &[Output]) -> Vec<TimerEvent> {
    outputs
        .iter()
        .filter_map(|output| match output {
            MVBAOutput::ScheduleTimer { timer_event, .. } => Some(timer_event.clone()),
            MVBAOutput::Send(_) => None,
        })
        .collect()
}

pub(super) fn timer_durations(outputs: &[Output]) -> Vec<(TimerEvent, TimestampDelta)> {
    outputs
        .iter()
        .filter_map(|output| match output {
            MVBAOutput::ScheduleTimer {
                duration,
                timer_event,
            } => Some((timer_event.clone(), *duration)),
            MVBAOutput::Send(_) => None,
        })
        .collect()
}

/// The views of the timeout certificates broadcast on their own in `outputs`
pub(super) fn forwarded_certificates(outputs: &[Output]) -> Vec<FallbackView> {
    broadcasts(outputs)
        .into_iter()
        .filter_map(|message| match message {
            Message::Tc(tc) => Some(tc.view),
            _ => None,
        })
        .collect()
}

/// The entries of every block request broadcast in `outputs`
pub(super) fn requested_entries(outputs: &[Output]) -> Vec<Lanes<Entry>> {
    broadcasts(outputs)
        .into_iter()
        .filter_map(|message| match message {
            Message::BlockRequest(request) => Some(request.entries.clone()),
            _ => None,
        })
        .collect()
}

/// The entries of the single prepare vote in `outputs`, if there is one
pub(super) fn prepared_entries(outputs: &[Output]) -> Option<Lanes<Entry>> {
    broadcasts(outputs)
        .into_iter()
        .find_map(|message| match message {
            Message::Prepare(vote) => Some(vote.vote.0.clone()),
            _ => None,
        })
}

pub(super) fn committed_entries(outputs: &[Output]) -> Option<Lanes<Entry>> {
    broadcasts(outputs)
        .into_iter()
        .find_map(|message| match message {
            Message::Commit(commit) => Some(commit.vote.0.clone()),
            _ => None,
        })
}

pub(super) fn decided_commit_qc(outputs: &[Output]) -> bool {
    broadcasts(outputs)
        .iter()
        .any(|message| matches!(message, Message::CommitQc(_)))
}

pub(super) fn timed_out_view(outputs: &[Output]) -> Option<FallbackView> {
    broadcasts(outputs)
        .into_iter()
        .find_map(|message| match message {
            Message::Timeout(timeout) => Some(timeout.view()),
            _ => None,
        })
}

/// The timeout this instance broadcast, whose `high_prep_qc` is what it
/// reports its lock to be
pub(super) fn timeout_message(outputs: &[Output]) -> Option<&TimeoutMsg> {
    broadcasts(outputs)
        .into_iter()
        .find_map(|message| match message {
            Message::Timeout(timeout) => Some(timeout),
            _ => None,
        })
}

pub(super) fn proposed(outputs: &[Output]) -> Option<&PrePrepareMsg> {
    broadcasts(outputs)
        .into_iter()
        .find_map(|message| match message {
            Message::PrePrepare(msg) => Some(msg),
            _ => None,
        })
}

/// An instance that has run the happy path in view 1 to a decision over
/// `block`. `node` must not lead view 1, so the proposal it accepts is the one
/// fed to it here
pub(super) fn decided(
    node: NodeId,
    block: &Metablock,
    validator_data: &Arc<ValidatorData>,
) -> MonadMvba {
    assert_ne!(
        node,
        leader_of(view(1)),
        "decided() feeds the proposal; the node must not lead view 1"
    );
    let mut instance = started(node, block, validator_data);

    let (leader, proposal) = pre_prepare(view(1), block, None);
    instance.handle_message(dummy_index(leader), proposal);
    feed_prepare_votes(&mut instance, view(1), &block.entries(), &quorum());
    feed_commit_votes(&mut instance, view(1), block, &quorum());

    instance
}

/// Start an instance that has proposed `block` and drained its start-up
/// outputs
pub(super) fn started(
    node: NodeId,
    block: &Metablock,
    validator_data: &Arc<ValidatorData>,
) -> MonadMvba {
    let mut instance = mvba(node, validator_data);
    instance.propose(block.clone());
    instance
}
