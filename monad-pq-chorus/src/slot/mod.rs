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

//! Quantum Chorus (Alg. 1) as a `SlotConsensus`. The ledger-visible
//! finalization is `Local(PqLocalOut::Event(PqEvent::Final))`; `Finalize`
//! closes the slot at halt (D4).
//!
//! On the fixed schedule (`docs/pq-fixed-schedule.md` §4) an instance may
//! also exist for a slot the validator did not open by its deadline: see
//! [`Participation`], [`QuantumChorus::not_participating`] and
//! [`QuantumChorus::participate`].

pub(crate) mod availability;
#[cfg(test)]
mod decline_tests;
pub mod evidence;
mod gadget;
mod retransmit;
mod second_round;
#[cfg(test)]
pub(crate) mod test_util;
#[cfg(test)]
mod tests;
pub(crate) mod verify;
mod votes;

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    convert::Infallible,
    sync::Arc,
};

use availability::ProposalAvailability;
use evidence::{Evidence, EvidenceLog};
use gadget::FinalizedTally;
use monad_mcp_cadence::{
    spec::ProposalHeader as _,
    stub::{
        Outbound, SlotConsensus, SlotOutput,
        types::{EpochHandle, EquivCert, ProposerSet, SlotOutOfBound},
    },
};
use monad_mcp_common::SlotScoped as _;
use retransmit::Retransmit;
use second_round::SecondRound;
use tracing::{debug, error, warn};
use verify::SignatureChecks;
use votes::VoteTally;

use crate::{
    coda::{Coda, CodaOutput},
    config::{PqSlotConfig, PqSlotContext, QuantumConfig, ReleaseChunks},
    da::{ChorusDAEvent, PqDACommand, ProposalDAEvent},
    finalization::{PqEvent, PqHalt, PqPath},
    message::{PathVoteBody, PqMessage, PqSlotMessage, VoteBody},
    quorum::Quorum,
    schedule::message::{PathVoteKind, RangePathVote, RangeVote, SignedRange, VoteKind},
    sig::{PqSigner, PqVerifier, Signed},
    types::{
        CodaValue, Entry, Metablock, NodeId, PathEntry, ProposalId, ProposalIndex, ProposalMap,
        Slot, TimestampDelta, coda_output_to_metablock, lane,
    },
};

/// An effect of a slot instance on a local component.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum PqLocalOut {
    DA(PqDACommand),
    /// What the slot reports to its observer. Not `CommitOptimistic`, whose
    /// data the runtime drops.
    Event(PqEvent),
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum PqTimer {
    /// D + Δ
    PathVoteGate,
    /// D + Δ + decode_grace
    DecodeGrace,
    /// D + 2Δ
    Adoption,
    /// 0: D + 2Δ + decode_grace (`lem:qv:acc-half`), 1: D + 4Δ +
    /// decode_grace (`lem:qv:acc-f`)
    Accountability(u8),
    /// the retransmission chain's generation
    Retransmit(u32),
    /// the Coda timeout of a view
    Coda(u64),
}

/// What the validator does in a slot (Lean `QChorus.lean`, the guard table
/// of `local_declined`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Participation {
    /// Opened by the gate: every rule of Alg. 1.
    Participating,
    /// Declined at the deadline, not opened: its all-⊥ vote is cast; only
    /// the steps of the empty outcome (all-fast-⊥ path vote, empty fast
    /// finalization) and the halting gadget, for any meta-block. Never a
    /// positive vote, a fallback entry, acceptance, adoption or Coda.
    Declined,
    /// Boot-guarded (design §7): no own vote or path vote ever; the gadget
    /// only.
    Passive,
}

/// The state a [`QuantumChorus::not_participating`] instance starts from:
/// what the validator already sent for the slot without an instance.
#[derive(Clone, Debug)]
pub struct DeclineSeed {
    /// The own all-⊥ range vote covering the slot; None: passive.
    pub own_vote: Option<RangeVote>,
    /// The own all-fast-⊥ range path vote covering the slot, if cast.
    pub own_path_vote: Option<RangePathVote>,
    /// Finalized empty already, on this path; its `Final` event was
    /// emitted and its `Finalized` sent.
    pub finalized: Option<PqPath>,
}

/// An own message with every entry ⊥ that the instance leaves to the
/// runtime (design §5): the runtime adds the slot to its own run of that
/// kind, signs and broadcasts the grown run at once, and hands the signed
/// range back ([`QuantumChorus::own_range_vote`],
/// [`QuantumChorus::own_range_path_vote`]). Decline is control flow only: a
/// vote with every entry ⊥ is the same message whether the slot was opened
/// or declined, and it travels in the sender's range either way.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum BotCast {
    /// the all-⊥ vote
    Vote,
    /// the all-fast-⊥ path vote
    PathVote,
    /// `Finalized` of the empty meta-block
    Finalized,
}

/// A sender's vote or path vote as an instance holds it: the per-slot
/// signed message, or the sender's signed range covering the slot, which
/// stands for the all-⊥ (all-fast-⊥) message of every slot in it.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Held<B, K> {
    Slot(Signed<B>),
    Range(SignedRange<K>),
}

pub type HeldVote = Held<VoteBody, VoteKind>;
pub type HeldPathVote = Held<PathVoteBody, PathVoteKind>;

impl<B, K> Held<B, K> {
    /// The per-slot signed message, the form evidence and proofs carry.
    pub fn signed(&self) -> Option<&Signed<B>> {
        match self {
            Self::Slot(signed) => Some(signed),
            Self::Range(_) => None,
        }
    }
}

// once-flags of the time guards; duplicate timer firings are no-ops (D17)
#[derive(Default)]
struct Gates {
    deadline_passed: bool,
    path_vote: bool,
    decode_grace_over: bool,
    adopt: bool,
    accountability: [bool; 2],
}

pub struct QuantumChorus {
    slot: Slot,
    me: NodeId,
    cfg: QuantumConfig,
    q: Quorum,
    k: usize,
    signer: Arc<dyn PqSigner>,
    verifier: Arc<dyn PqVerifier>,
    validators: Arc<[NodeId]>,
    // None: the epoch could not name the proposers; the slot is inert
    proposers: Option<ProposerSet>,

    // Alg. 1 local variables
    chunk: Vec<Option<ProposalId>>,
    path_vote: Option<ProposalMap<PathEntry>>,
    adopted: Option<Metablock>,
    finalized: Option<(Metablock, PqPath)>,
    halted: bool,
    sent_vote: bool,
    speculated: bool,
    released: bool,
    participation: Participation,
    votes: BTreeMap<NodeId, HeldVote>,
    path_votes: BTreeMap<NodeId, HeldPathVote>,
    // what this validator signed, recognized when it loops back
    own_vote: Option<Signed<VoteBody>>,
    own_path_vote: Option<Signed<PathVoteBody>>,
    checks: SignatureChecks,

    // the root chosen for the decode case of the path vote, fixed once made
    fallback_choice: Vec<Option<ProposalId>>,
    tally: VoteTally,
    second: SecondRound,
    gadget: FinalizedTally,
    da: Vec<ProposalAvailability>,
    // positive voters last announced with PullRoot, per (j, root)
    pulled: HashMap<(ProposalIndex, ProposalId), usize>,
    // announced roots not yet resolved, re-pulled on every retransmission
    unresolved_pulls: Vec<(ProposalIndex, ProposalId)>,
    // roots voted for by f+1 whose header has not been seen
    missing_headers: Vec<(ProposalIndex, ProposalId)>,
    gates: Gates,
    coda: Coda<Entry>,
    retransmit: Retransmit,
    // a peer message re-armed a backed-off retransmission chain since the
    // runtime last asked (FS-17: the runtime then resets every instance)
    backoff_reset: bool,
    // all-⊥ messages go to the runtime's ranges, not per slot (BotCast)
    bot_in_ranges: bool,
    bot_casts: Vec<BotCast>,
    evidence: EvidenceLog,
    outputs: VecDeque<SlotOutput<QuantumChorus>>,
}

impl SlotConsensus for QuantumChorus {
    type Config = PqSlotConfig;
    type Context = PqSlotContext;
    type Message = PqSlotMessage;
    type Timer = PqTimer;
    // never emitted: events go out as PqLocalOut::Event
    type OptimisticCommitData = Infallible;
    type FinalizationData = PqHalt;
    type LocalIn = ChorusDAEvent;
    type LocalOut = PqLocalOut;

    // Never fails: a slot whose proposers cannot be named opens inert, as
    // before the epoch handle. The prototype runs one epoch, whose
    // validators are the context's.
    fn context_at(
        config: &PqSlotConfig,
        slot: Slot,
        epoch_handle: &EpochHandle,
    ) -> Result<PqSlotContext, SlotOutOfBound> {
        let proposers = match epoch_handle.proposers_at(slot) {
            Ok(proposers) => Some(proposers),
            Err(SlotOutOfBound) => {
                // a wiring error: this slot never completes
                error!(?slot, "proposers unavailable, slot inert");
                None
            }
        };
        Ok(PqSlotContext {
            slot,
            quantum: config.quantum.clone(),
            context: config.context.clone(),
            proposers,
            bot_in_ranges: false,
        })
    }

    fn new(context: PqSlotContext) -> Self {
        let PqSlotContext {
            slot,
            quantum: cfg,
            context: ctx,
            proposers,
            bot_in_ranges,
        } = context;
        // an inert slot has no lanes
        let k = proposers.as_ref().map_or(0, ProposerSet::num_lanes);
        let q = ctx.quorum();
        let retransmit = Retransmit::new(cfg.retransmit_interval, cfg.retransmit_backoff_limit);
        Self {
            slot,
            me: ctx.node_id,
            cfg,
            q,
            k,
            signer: ctx.signer.clone(),
            verifier: ctx.verifier.clone(),
            validators: ctx.validators().clone(),
            proposers,
            chunk: vec![None; k],
            path_vote: None,
            adopted: None,
            finalized: None,
            halted: false,
            sent_vote: false,
            speculated: false,
            released: false,
            participation: Participation::Participating,
            votes: BTreeMap::new(),
            path_votes: BTreeMap::new(),
            own_vote: None,
            own_path_vote: None,
            checks: SignatureChecks::default(),
            fallback_choice: vec![None; k],
            tally: VoteTally::new(k),
            second: SecondRound::new(q, k),
            gadget: FinalizedTally::default(),
            da: vec![ProposalAvailability::default(); k],
            pulled: HashMap::new(),
            unresolved_pulls: Vec::new(),
            missing_headers: Vec::new(),
            gates: Gates::default(),
            coda: Coda::new(slot, ctx.node_id, ctx.validators().clone(), q, k),
            retransmit,
            backoff_reset: false,
            bot_in_ranges,
            bot_casts: Vec::new(),
            evidence: EvidenceLog::default(),
            outputs: VecDeque::new(),
        }
    }

    fn handle_deadline(&mut self) {
        self.deadline_passed_since(TimestampDelta::ZERO);
    }

    fn handle_message(&mut self, sender: NodeId, message: PqSlotMessage) {
        debug_assert_eq!(message.slot(), self.slot);
        if self.inactive() {
            return;
        }
        match message.message {
            PqMessage::Vote(vote) => self.on_vote(sender, Held::Slot(vote), false),
            PqMessage::PathVote(path_vote) => {
                self.on_path_vote(sender, Held::Slot(path_vote), false)
            }
            PqMessage::Finalized(metablock) => self.on_finalized(sender, metablock),
            PqMessage::Coda(message) => self.coda.handle_message(sender, message),
        }
        self.settle();
    }

    fn handle_timer(&mut self, timer: PqTimer) {
        if self.inactive() {
            return;
        }
        match timer {
            PqTimer::PathVoteGate | PqTimer::DecodeGrace | PqTimer::Adoption => {
                self.pass_gate(&timer)
            }
            PqTimer::Accountability(round) => self.on_accountability(round),
            PqTimer::Retransmit(generation) => self.on_retransmit(generation),
            PqTimer::Coda(view) => self.coda.on_timeout(view),
        }
        self.settle();
    }

    // ln:qv:chunk
    fn handle_input(&mut self, event: ChorusDAEvent) {
        if self.inactive() {
            return;
        }
        let ChorusDAEvent { j, event } = event;
        let j = usize::from(j);
        if j >= self.k || self.vacant(j) {
            return;
        }
        let participating = self.participating();
        if participating && self.cfg.release_chunks == ReleaseChunks::Receipt {
            self.release_chunks();
        }
        let seen = match &event {
            ProposalDAEvent::HeaderSeen(header) => Some(header.pid()),
            _ => None,
        };
        if let Some(EquivCert(a, b)) = self.da[j].ingest(event) {
            self.file(Evidence::EquivocatingHeaders { j, a, b });
        }
        if let Some(pid) = seen {
            self.missing_headers.retain(|missing| *missing != (j, pid));
        }
        if participating && !self.gates.deadline_passed && self.chunk[j].is_none() {
            self.chunk[j] = self.da[j].fetch_proposal().map(|header| header.pid());
        }
        self.settle();
    }

    fn poll(&mut self) -> Option<SlotOutput<Self>> {
        self.outputs.pop_front()
    }
}

impl QuantumChorus {
    /// An instance for a slot the validator has not opened and whose
    /// deadline has passed: declined (its all-⊥ vote cast) or passive. It
    /// takes only the steps [`Participation`] allows until
    /// [`Self::participate`]; it never sends a message conflicting with the
    /// seed.
    pub fn not_participating(context: PqSlotContext, seed: DeclineSeed) -> Self {
        let mut this = Self::new(context);
        this.gates.deadline_passed = true;
        // one vote per validator and slot: a declined slot's is its ⊥
        // vote, a passive slot's is unknown and never cast
        this.sent_vote = true;
        this.participation = match seed.own_vote {
            Some(_) => Participation::Declined,
            None => Participation::Passive,
        };
        let me = this.me;
        if let Some(range) = seed.own_vote {
            this.on_vote(me, Held::Range(range), true);
        }
        if let Some(range) = seed.own_path_vote {
            debug_assert_eq!(this.participation, Participation::Declined);
            let entries = ProposalMap::new(this.k, |_| PathEntry::Fast(Entry::Bot));
            this.path_vote = Some(entries);
            this.on_path_vote(me, Held::Range(range), true);
        }
        if let Some(path) = seed.finalized {
            let empty = ProposalMap::new(this.k, |_| Entry::Bot);
            this.finalized = Some((empty.clone(), path));
            this.gadget.add(me, empty);
        }
        this.settle();
        this
    }

    /// The deadline passed `since` ago (the runtime ran late, e.g. after a
    /// clock jump): the timers stay relative to the deadline (D10). Gates
    /// already due pass at once; accountability rounds already due are
    /// skipped, as the lateness is this validator's own.
    pub fn deadline_passed_since(&mut self, since: TimestampDelta) {
        if self.inactive() || self.gates.deadline_passed {
            return;
        }
        self.gates.deadline_passed = true;
        let delta = self.cfg.delta;
        let grace = self.cfg.decode_grace;
        for (offset, timer) in [
            (delta, PqTimer::PathVoteGate),
            (delta + grace, PqTimer::DecodeGrace),
            (delta * 2, PqTimer::Adoption),
            (delta * 2 + grace, PqTimer::Accountability(0)),
            (delta * 4 + grace, PqTimer::Accountability(1)),
        ] {
            match offset.as_nanos().checked_sub(since.as_nanos()) {
                Some(left) if left > 0 => self.schedule(TimestampDelta::from_nanos(left), timer),
                _ => match timer {
                    PqTimer::Accountability(round) => {
                        self.gates.accountability[round as usize] = true
                    }
                    timer => self.pass_gate(&timer),
                },
            }
        }
        self.settle();
    }

    /// The gate opened a declined slot after its deadline: the instance
    /// continues from its state, its vote cast (Lean: `participate` after
    /// `decline`). The time guards `D + Δ` and `D + 2Δ` stay relative to the
    /// deadline (D10): those `since_deadline` already passed hold at once.
    /// A declined slot is not timely, so no accountability evidence.
    pub fn participate(&mut self, since_deadline: TimestampDelta) {
        if self.participation != Participation::Declined {
            debug_assert!(
                self.participation == Participation::Participating,
                "a passive slot is never opened"
            );
            return;
        }
        self.participation = Participation::Participating;
        self.gates.accountability = [true, true];
        if self.inactive() {
            return;
        }
        let delta = self.cfg.delta;
        let grace = self.cfg.decode_grace;
        for (offset, timer) in [
            (delta, PqTimer::PathVoteGate),
            (delta + grace, PqTimer::DecodeGrace),
            (delta * 2, PqTimer::Adoption),
        ] {
            match offset.as_nanos().checked_sub(since_deadline.as_nanos()) {
                Some(left) if left > 0 => self.schedule(TimestampDelta::from_nanos(left), timer),
                _ => self.pass_gate(&timer),
            }
        }
        self.settle();
    }

    /// A vote the caller verified: a per-slot vote, or the sender's range
    /// covering this slot.
    pub fn inject_vote(&mut self, sender: NodeId, vote: HeldVote) {
        if self.inactive() {
            return;
        }
        self.on_vote(sender, vote, true);
        self.settle();
    }

    /// A path vote the caller verified, as [`Self::inject_vote`].
    pub fn inject_path_vote(&mut self, sender: NodeId, path_vote: HeldPathVote) {
        if self.inactive() {
            return;
        }
        self.on_path_vote(sender, path_vote, true);
        self.settle();
    }

    /// The own all-⊥ vote the runtime signed as part of its range for a
    /// [`BotCast::Vote`]: held as the own vote, as a looped-back per-slot
    /// vote was.
    pub fn own_range_vote(&mut self, range: RangeVote) {
        if self.inactive() {
            return;
        }
        let me = self.me;
        self.on_vote(me, Held::Range(range), true);
        self.settle();
    }

    /// As [`Self::own_range_vote`], for a [`BotCast::PathVote`].
    pub fn own_range_path_vote(&mut self, range: RangePathVote) {
        if self.inactive() {
            return;
        }
        let me = self.me;
        self.on_path_vote(me, Held::Range(range), true);
        self.settle();
    }

    /// The all-⊥ messages cast since asked, for the runtime's ranges.
    pub fn take_bot_casts(&mut self) -> Vec<BotCast> {
        std::mem::take(&mut self.bot_casts)
    }

    pub fn slot(&self) -> Slot {
        self.slot
    }

    pub fn participation(&self) -> Participation {
        self.participation
    }

    pub fn is_halted(&self) -> bool {
        self.halted
    }

    /// The finalized meta-block and its path, once finalized.
    pub fn finalized(&self) -> Option<&(Metablock, PqPath)> {
        self.finalized.as_ref()
    }

    /// Whether the slot entered the fallback (Coda has its input).
    pub fn in_fallback(&self) -> bool {
        self.adopted.is_some()
    }

    /// Whether a range vote of `sender` would tell the instance anything:
    /// it holds no vote of the sender, or one with a root (a conflict).
    pub fn wants_range_vote(&self, sender: &NodeId) -> bool {
        self.votes.get(sender).is_none_or(|held| {
            vote_entries(held, self.k)
                .into_iter()
                .any(|e| e != Entry::Bot)
        })
    }

    /// As [`Self::wants_range_vote`], for an all-fast-⊥ range path vote.
    pub fn wants_range_path_vote(&self, sender: &NodeId) -> bool {
        self.path_votes.get(sender).is_none_or(|held| {
            path_vote_entries(held, self.k)
                .into_iter()
                .any(|e| e != PathEntry::Fast(Entry::Bot))
        })
    }

    /// Whether a `Finalized` of `sender` would tell the instance anything:
    /// the gadget counts one per sender (R-5).
    pub fn wants_finalized(&self, sender: &NodeId) -> bool {
        !self.gadget.has(sender)
    }

    /// Outputs not yet polled (the runtime's drain check).
    pub fn has_output(&self) -> bool {
        !self.outputs.is_empty()
    }

    /// The number of proposal indices of the slot.
    pub fn num_lanes(&self) -> usize {
        self.k
    }

    fn participating(&self) -> bool {
        self.participation == Participation::Participating
    }

    fn pass_gate(&mut self, timer: &PqTimer) {
        match timer {
            PqTimer::PathVoteGate => self.gates.path_vote = true,
            PqTimer::DecodeGrace => self.gates.decode_grace_over = true,
            PqTimer::Adoption => self.gates.adopt = true,
            _ => {}
        }
    }

    fn inactive(&self) -> bool {
        self.halted || self.proposers.is_none()
    }

    // M4: no proposer may propose at a vacant index; its entry is fixed ⊥
    fn vacant(&self, j: ProposalIndex) -> bool {
        self.proposer(j).is_none()
    }

    fn proposer(&self, j: ProposalIndex) -> Option<NodeId> {
        self.proposers.as_ref()?.proposer(lane(j)?)
    }

    fn is_validator(&self, node: &NodeId) -> bool {
        self.validators.binary_search(node).is_ok()
    }

    fn roots_only_at_occupied(&self, values: impl Iterator<Item = Entry>) -> bool {
        values
            .enumerate()
            .all(|(j, value)| value == Entry::Bot || !self.vacant(j))
    }

    // every rule fires as soon as its condition holds
    fn settle(&mut self) {
        while !self.halted {
            let mut changed = self.try_vote();
            changed |= self.try_accept();
            changed |= self.try_path_vote();
            changed |= self.try_speculate();
            changed |= self.try_fast_finalize();
            changed |= self.try_adopt();
            changed |= self.drain_coda();
            changed |= self.try_gadget();
            if !changed {
                break;
            }
        }
    }

    // a new peer message: retransmit at the base interval again
    fn progress(&mut self) {
        if let Some((generation, gap)) = self.retransmit.progress() {
            self.backoff_reset = true;
            self.schedule(gap, PqTimer::Retransmit(generation));
        }
    }

    /// FS-17: a chain that backed off retransmits again from the base
    /// interval (the runtime calls this on every instance once any shows
    /// progress, or the decline book decides: the stall is over for all of
    /// them, and the chains of one slot fire in phase at every node).
    pub fn reset_backoff(&mut self) {
        if let Some((generation, gap)) = self.retransmit.progress() {
            self.schedule(gap, PqTimer::Retransmit(generation));
        }
    }

    /// Whether a peer message re-armed a backed-off chain, since asked.
    pub fn take_backoff_reset(&mut self) -> bool {
        std::mem::take(&mut self.backoff_reset)
    }

    // ln:qv:vote, at D or early once every occupied index has a chunk
    fn try_vote(&mut self) -> bool {
        if self.sent_vote || !self.participating() {
            return false;
        }
        let early =
            self.cfg.early_vote && (0..self.k).all(|j| self.vacant(j) || self.chunk[j].is_some());
        if !self.gates.deadline_passed && !early {
            return false;
        }
        self.sent_vote = true;
        let entries = ProposalMap::new(self.k, |j| self.chunk[j].map_or(Entry::Bot, Entry::Root));
        if self.cast_in_range(entries.as_ref().into_iter().all(|e| *e == Entry::Bot)) {
            debug!(slot = ?self.slot, "all-⊥ vote cast in the own range");
            self.bot_casts.push(BotCast::Vote);
            if self.cfg.release_chunks == ReleaseChunks::Vote {
                self.release_chunks();
            }
            return true;
        }
        let vote = Signed::sign(
            self.slot,
            self.me,
            VoteBody { entries },
            self.signer.as_ref(),
        );
        debug!(slot = ?self.slot, early = !self.gates.deadline_passed, "vote cast");
        self.own_vote = Some(vote.clone());
        self.broadcast(PqMessage::Vote(vote));
        if self.cfg.release_chunks == ReleaseChunks::Vote {
            self.release_chunks();
        }
        true
    }

    // ln:qv:allornothing, without chunks (D1, D2). `verified`: the caller
    // checked the signature. A validator that does not participate takes
    // only all-⊥ votes (VoteNotOwed); it is owed the rest from its opening.
    fn on_vote(&mut self, sender: NodeId, vote: HeldVote, verified: bool) {
        if !self.is_validator(&sender) {
            return;
        }
        let entries = match &vote {
            Held::Slot(signed) if signed.body.entries.size() == self.k => {
                signed.body.entries.clone()
            }
            Held::Range(range) if range.range.contains(self.slot) => {
                ProposalMap::new(self.k, |_| Entry::Bot)
            }
            _ => return,
        };
        let all_bot = entries.as_ref().into_iter().all(|e| *e == Entry::Bot);
        if !self.participating() && !all_bot {
            return;
        }
        if let Some(first) = self.votes.get(&sender).cloned() {
            if vote_entries(&first, self.k) != entries
                && (verified || self.verify_vote(sender, &vote))
            {
                let evidence = match (first, vote) {
                    (Held::Slot(a), Held::Slot(b)) => Evidence::ConflictingVotes {
                        signer: sender,
                        a,
                        b,
                    },
                    (Held::Range(range), Held::Slot(vote))
                    | (Held::Slot(vote), Held::Range(range)) => Evidence::ConflictingRangeVote {
                        signer: sender,
                        range,
                        vote,
                    },
                    (Held::Range(_), Held::Range(_)) => unreachable!("ranges are all-⊥"),
                };
                self.file(evidence);
            }
            return;
        }
        if !verified && !self.verify_vote(sender, &vote) {
            debug!(slot = ?self.slot, ?sender, "vote with an invalid signature");
            return;
        }
        if !self.roots_only_at_occupied(entries.as_ref().into_iter().copied()) {
            debug!(slot = ?self.slot, ?sender, "vote with a root at a vacant index");
            return;
        }
        let positives = self.tally.add(sender, &entries);
        self.votes.insert(sender, vote);
        self.progress();
        for (j, pid) in positives {
            self.request_root(j, pid);
        }
    }

    // own looped-back votes are not verified; failed checks are remembered
    fn verify_vote(&mut self, sender: NodeId, vote: &HeldVote) -> bool {
        let verifier = self.verifier.as_ref();
        match vote {
            Held::Slot(signed) => {
                let own = self.own_vote.as_ref();
                (self.checks).check(self.slot, self.me, sender, signed, own, verifier)
            }
            Held::Range(range) => (self.checks).check_range(sender, range, verifier),
        }
    }

    fn verify_path_vote(&mut self, sender: NodeId, path_vote: &HeldPathVote) -> bool {
        let verifier = self.verifier.as_ref();
        match path_vote {
            Held::Slot(signed) => {
                let own = self.own_path_vote.as_ref();
                (self.checks).check(self.slot, self.me, sender, signed, own, verifier)
            }
            Held::Range(range) => (self.checks).check_range(sender, range, verifier),
        }
    }

    // §4.2: pull a root with f+1 positive voters, and its header if unseen
    fn request_root(&mut self, j: ProposalIndex, pid: ProposalId) {
        if self.tally.positive(j, &pid) < self.q.weak {
            return;
        }
        let voters = self.peer_voters(j, &pid);
        let announced = self.pulled.entry((j, pid)).or_default();
        if !self.da[j].is_resolved(&pid) && voters.len() > *announced {
            if *announced == 0 {
                self.unresolved_pulls.push((j, pid));
            }
            *announced = voters.len();
            let command = PqDACommand::PullRoot { j, pid, voters };
            self.command_da(command);
        }
        if self.da[j].header_for(&pid).is_none() && !self.missing_headers.contains(&(j, pid)) {
            self.missing_headers.push((j, pid));
            self.pull_header(j, pid);
        }
    }

    // the positive voters of (j, pid) to pull from: everyone but us
    fn peer_voters(&self, j: ProposalIndex, pid: &ProposalId) -> Vec<NodeId> {
        self.tally
            .positive_voters(j, pid)
            .into_iter()
            .flatten()
            .copied()
            .filter(|voter| *voter != self.me)
            .collect()
    }

    fn pull_header(&mut self, j: ProposalIndex, pid: ProposalId) {
        let holders = self.peer_voters(j, &pid);
        if holders.is_empty() {
            return;
        }
        let command = PqDACommand::PullHeader {
            j,
            missing: vec![(pid, holders.into_iter().collect())],
        };
        self.command_da(command);
    }

    fn on_path_vote(&mut self, sender: NodeId, path_vote: HeldPathVote, verified: bool) {
        if !self.is_validator(&sender) {
            return;
        }
        let entries = match &path_vote {
            Held::Slot(signed) if signed.body.entries.size() == self.k => {
                signed.body.entries.clone()
            }
            Held::Range(range) if range.range.contains(self.slot) => {
                ProposalMap::new(self.k, |_| PathEntry::Fast(Entry::Bot))
            }
            _ => return,
        };
        let all_fast_bot = entries
            .as_ref()
            .into_iter()
            .all(|e| *e == PathEntry::Fast(Entry::Bot));
        if !self.participating() && !all_fast_bot {
            return;
        }
        if let Some(first) = self.path_votes.get(&sender).cloned() {
            if path_vote_entries(&first, self.k) != entries
                && (verified || self.verify_path_vote(sender, &path_vote))
            {
                let evidence = match (first, path_vote) {
                    (Held::Slot(a), Held::Slot(b)) => Evidence::ConflictingPathVotes {
                        signer: sender,
                        a,
                        b,
                    },
                    (Held::Range(range), Held::Slot(path_vote))
                    | (Held::Slot(path_vote), Held::Range(range)) => {
                        Evidence::ConflictingRangePathVote {
                            signer: sender,
                            range,
                            path_vote,
                        }
                    }
                    (Held::Range(_), Held::Range(_)) => unreachable!("ranges are all-fast-⊥"),
                };
                self.file(evidence);
            }
            return;
        }
        if !verified && !self.verify_path_vote(sender, &path_vote) {
            debug!(slot = ?self.slot, ?sender, "path vote with an invalid signature");
            return;
        }
        let values = entries.as_ref().into_iter().map(PathEntry::value);
        if !self.roots_only_at_occupied(values) {
            debug!(slot = ?self.slot, ?sender, "path vote with a root at a vacant index");
            return;
        }
        self.second.add(sender, &entries);
        self.path_votes.insert(sender, path_vote);
        self.progress();
    }

    // ln:qv:accept: a fast entry is corroborated by f+1 matching votes; a
    // root additionally needs DA to have resolved it (D1)
    fn try_accept(&mut self) -> bool {
        if !self.participating() {
            return false;
        }
        let (tally, da, weak) = (&self.tally, &self.da, self.q.weak);
        self.second.try_accept(|j, value| match value {
            Entry::Root(pid) => tally.positive(j, &pid) >= weak && da[j].is_resolved(&pid),
            Entry::Bot => tally.negative(j) >= weak,
        })
    }

    // ln:qv:pathvote, at D + Δ with 2f+1 votes, or early when every index
    // has 2f+1 matching entries
    fn try_path_vote(&mut self) -> bool {
        if self.path_vote.is_some() {
            return false;
        }
        match self.participation {
            Participation::Participating => {}
            Participation::Passive => return false,
            // only the all-fast-⊥ path vote, from 2f+1 ⊥ at every index
            Participation::Declined => {
                let strong = self.q.strong;
                if !(0..self.k).all(|j| self.tally.quorum_value(j, strong) == Some(Entry::Bot)) {
                    return false;
                }
                let entries = ProposalMap::new(self.k, |_| PathEntry::Fast(Entry::Bot));
                return self.cast_path_vote(entries, true);
            }
        }
        let strong = self.q.strong;
        let all_fast = (0..self.k).all(|j| self.tally.quorum_value(j, strong).is_some());
        let gate = self.gates.path_vote && self.votes.len() >= strong;
        if !all_fast && !gate {
            return false;
        }
        let mut entries = Vec::with_capacity(self.k);
        for j in 0..self.k {
            match self.path_entry(j) {
                Some(entry) => entries.push(entry),
                // waiting for an f+1-voted root to resolve
                None => return false,
            }
        }
        let entries = ProposalMap::new(self.k, |j| entries[j]);
        self.cast_path_vote(entries, all_fast)
    }

    fn cast_path_vote(&mut self, entries: ProposalMap<PathEntry>, all_fast: bool) -> bool {
        self.path_vote = Some(entries.clone());
        let all_fast_bot = entries
            .as_ref()
            .into_iter()
            .all(|e| *e == PathEntry::Fast(Entry::Bot));
        if self.cast_in_range(all_fast_bot) {
            debug!(slot = ?self.slot, "all-fast-⊥ path vote cast in the own range");
            self.bot_casts.push(BotCast::PathVote);
            return true;
        }
        let path_vote = Signed::sign(
            self.slot,
            self.me,
            PathVoteBody { entries },
            self.signer.as_ref(),
        );
        debug!(slot = ?self.slot, all_fast, "path vote cast");
        self.own_path_vote = Some(path_vote.clone());
        self.broadcast(PqMessage::PathVote(path_vote));
        true
    }

    fn path_entry(&mut self, j: ProposalIndex) -> Option<PathEntry> {
        // ln:qv:fastroot, ln:qv:fastbot
        if let Some(value) = self.tally.quorum_value(j, self.q.strong) {
            return Some(PathEntry::Fast(value));
        }
        // ln:qv:decode: the f+1-voted root, fixed once chosen
        if self.fallback_choice[j].is_none() {
            self.fallback_choice[j] = self.tally.leading_root(j, self.q.weak);
        }
        let Some(pid) = self.fallback_choice[j] else {
            return Some(PathEntry::Fallback(Entry::Bot));
        };
        match self.da[j].checked(&pid) {
            Some(value) => Some(PathEntry::Fallback(value)),
            None if self.gates.decode_grace_over => Some(PathEntry::Fallback(Entry::Bot)),
            None => None,
        }
    }

    // ln:qv:speccheck, ln:qv:speculate
    fn try_speculate(&mut self) -> bool {
        if self.speculated || self.finalized.is_some() || !self.participating() {
            return false;
        }
        let Some(entries) = &self.path_vote else {
            return false;
        };
        let mut values = Vec::with_capacity(self.k);
        for j in 0..self.k {
            match entries[j] {
                PathEntry::Fallback(_) => {
                    self.speculated = true;
                    return false;
                }
                PathEntry::Fast(Entry::Bot) => values.push(Entry::Bot),
                PathEntry::Fast(Entry::Root(pid)) => match self.da[j].checked(&pid) {
                    Some(value) => values.push(value),
                    None => return false,
                },
            }
        }
        self.speculated = true;
        let metablock = ProposalMap::new(self.k, |j| values[j]);
        self.event(PqEvent::Speculative { metablock });
        true
    }

    // ln:qv:fastcheck, ln:qv:fastdecide
    fn try_fast_finalize(&mut self) -> bool {
        if self.finalized.is_some() || self.participation == Participation::Passive {
            return false;
        }
        let participating = self.participating();
        let mut values = Vec::with_capacity(self.k);
        let mut voters = std::collections::BTreeSet::new();
        for j in 0..self.k {
            let Some((value, senders)) = self.second.fast_quorum(j) else {
                return false;
            };
            // a declined validator finalizes only the empty meta-block
            if !participating && value != Entry::Bot {
                return false;
            }
            let checked = match value {
                Entry::Bot => Some(Entry::Bot),
                Entry::Root(pid) if self.tally.positive(j, &pid) >= self.q.weak => {
                    self.da[j].checked(&pid)
                }
                Entry::Root(_) => None,
            };
            let Some(checked) = checked else {
                return false;
            };
            values.push(checked);
            voters.extend(senders.iter().copied());
        }
        // the proof carries per-slot path votes; a range's is not one
        let path_votes = voters
            .into_iter()
            .filter_map(|voter| Some((voter, self.path_votes[&voter].signed()?.clone())))
            .collect();
        let metablock = ProposalMap::new(self.k, |j| values[j]);
        self.finalize(metablock, PqPath::Fast, None, path_votes);
        true
    }

    // ln:qv:adopt, ln:qv:input, at D + 2Δ once every index has a clean set
    fn try_adopt(&mut self) -> bool {
        if self.adopted.is_some()
            || !self.participating()
            || !self.gates.adopt
            || !self.second.all_clean()
        {
            return false;
        }
        let mut values = Vec::with_capacity(self.k);
        for j in 0..self.k {
            let value = match self.vacant(j) {
                true => Some(Entry::Bot),
                false => self.second.adopt(j, |pid| self.da[j].checked(pid)),
            };
            match value {
                Some(value) => values.push(value),
                None => return false,
            }
        }
        let adopted = ProposalMap::new(self.k, |j| values[j]);
        debug!(slot = ?self.slot, ?adopted, "entering fallback coda");
        self.coda
            .start(adopted.as_ref().map(|value| CodaValue::Value(*value)));
        self.adopted = Some(adopted);
        true
    }

    fn drain_coda(&mut self) -> bool {
        let mut changed = false;
        while let Some(output) = self.coda.poll() {
            changed = true;
            match output {
                CodaOutput::Broadcast(message) => self.broadcast(PqMessage::Coda(message)),
                CodaOutput::ScheduleTimeout(view) => {
                    self.schedule(self.cfg.coda_timeout(), PqTimer::Coda(view))
                }
                CodaOutput::Abandon { below } => self.retransmit.abandon_coda_below(below),
                // ln:qv:fallbackdecide
                CodaOutput::Decide { metablock, view } => {
                    debug!(slot = self.slot.get(), view, "coda decided");
                    let metablock = coda_output_to_metablock(&metablock);
                    self.finalize(metablock, PqPath::Coda, Some(view), Vec::new());
                }
            }
        }
        changed
    }

    fn on_finalized(&mut self, sender: NodeId, metablock: Metablock) {
        if self.is_validator(&sender)
            && metablock.size() == self.k
            && self.roots_only_at_occupied(metablock.as_ref().into_iter().copied())
            && self.gadget.add(sender, metablock)
        {
            self.progress();
        }
    }

    // ln:qv:echo, ln:qv:halt
    fn try_gadget(&mut self) -> bool {
        if self.finalized.is_none()
            && let Some(metablock) = self.gadget.reached(self.q.weak).cloned()
        {
            self.finalize(metablock, PqPath::Gadget, None, Vec::new());
        }
        let Some(metablock) = self.gadget.reached(self.q.strong).cloned() else {
            return false;
        };
        if self.finalized.is_none() {
            self.finalize(metablock, PqPath::Gadget, None, Vec::new());
        }
        self.halt();
        true
    }

    fn finalize(
        &mut self,
        metablock: Metablock,
        path: PqPath,
        at_view: Option<u64>,
        path_votes: evidence::SignedPathVotes,
    ) {
        if self.finalized.is_some() {
            return;
        }
        self.finalized = Some((metablock.clone(), path));
        debug!(slot = ?self.slot, ?path, ?metablock, "finalized");
        let empty = metablock.as_ref().into_iter().all(|e| *e == Entry::Bot);
        if self.cast_in_range(empty) {
            // the own Finalized counts at once; no loopback of a range
            let me = self.me;
            self.gadget.add(me, metablock.clone());
            self.bot_casts.push(BotCast::Finalized);
        } else {
            self.broadcast(PqMessage::Finalized(metablock.clone()));
        }
        for j in 0..self.k {
            let pid = metablock[j].root();
            self.command_da(PqDACommand::PinFinal { j, pid });
        }
        for j in 0..self.k {
            let Entry::Root(pid) = metablock[j] else {
                continue;
            };
            // senders of ⟨fallback, pid⟩ decoded it (ln:qv:decode)
            let node_ids: Vec<NodeId> = self
                .path_votes
                .iter()
                .filter_map(|(sender, vote)| Some((sender, vote.signed()?)))
                .filter(|(_, vote)| vote.body.entries[j] == PathEntry::Fallback(Entry::Root(pid)))
                .map(|(sender, _)| *sender)
                .collect();
            if !node_ids.is_empty() {
                let command = PqDACommand::AddDecodedHolders { j, pid, node_ids };
                self.command_da(command);
            }
        }
        self.event(PqEvent::Final {
            metablock,
            path,
            at_view,
            path_votes,
        });
    }

    fn halt(&mut self) {
        if self.halted {
            return;
        }
        let Some((metablock, path)) = self.finalized.clone() else {
            return;
        };
        self.halted = true;
        self.retransmit.stop();
        debug!(slot = ?self.slot, "halted");
        self.outputs
            .push_back(SlotOutput::Finalize(PqHalt { metablock, path }));
    }

    fn on_retransmit(&mut self, generation: u32) {
        let Some((next, gap, alive)) = self.retransmit.fire(generation) else {
            return;
        };
        let alive = alive.to_vec();
        for message in alive {
            self.send(message);
        }
        let da = &self.da;
        self.unresolved_pulls
            .retain(|(j, pid)| !da[*j].is_resolved(pid));
        for (j, pid) in self.unresolved_pulls.clone() {
            let voters = self.peer_voters(j, &pid);
            let command = PqDACommand::PullRoot { j, pid, voters };
            self.command_da(command);
        }
        for (j, pid) in self.missing_headers.clone() {
            self.pull_header(j, pid);
        }
        self.schedule(gap, PqTimer::Retransmit(next));
    }

    // §11: evidence for a slot that missed its timely-slot bound
    fn on_accountability(&mut self, round: u8) {
        let Some(done) = self.gates.accountability.get_mut(round as usize) else {
            return;
        };
        if std::mem::replace(done, true) || self.finalized.is_some() {
            return;
        }
        match round {
            0 => self.detect_partial_dissemination(),
            _ => self.detect_fallback_quorum(),
        }
    }

    // lem:qv:acc-half (2): a header with ⌊f/2⌋+1 negative votes
    fn detect_partial_dissemination(&mut self) {
        let threshold = self.q.f / 2 + 1;
        for j in 0..self.k {
            if self.vacant(j) {
                continue;
            }
            let Some(header) = self.da[j].first_header().cloned() else {
                continue;
            };
            // design §5: an all-⊥ vote travels in its sender's range,
            // whether the sender opened the slot or declined it; both count
            // (the lemma presumes a timely slot, which no correct validator
            // declines)
            let mut negatives = Vec::new();
            let mut negative_ranges = Vec::new();
            for voter in self.tally.negative_voters(j) {
                match &self.votes[voter] {
                    Held::Slot(vote) => negatives.push((*voter, vote.clone())),
                    Held::Range(range) => negative_ranges.push((*voter, range.clone())),
                }
            }
            if negatives.len() + negative_ranges.len() >= threshold {
                self.file(Evidence::PartialDissemination {
                    j,
                    header,
                    negatives,
                    negative_ranges,
                });
            }
        }
    }

    // lem:qv:acc-f case 1, and the vote dump for case 2 (D20)
    fn detect_fallback_quorum(&mut self) {
        for j in 0..self.k {
            let Some(proposer) = self.proposer(j) else {
                continue;
            };
            let path_votes: Vec<_> = self
                .path_votes
                .iter()
                .filter_map(|(sender, vote)| Some((*sender, vote.signed()?.clone())))
                .filter(|(_, vote)| !vote.body.entries[j].is_fast())
                .collect();
            if path_votes.len() >= self.q.strong {
                self.file(Evidence::FallbackQuorum {
                    j,
                    proposer,
                    path_votes,
                });
            }
        }
        let (mut votes, mut range_votes) = (Vec::new(), Vec::new());
        for (sender, vote) in &self.votes {
            match vote {
                Held::Slot(vote) => votes.push((*sender, vote.clone())),
                Held::Range(range) => range_votes.push((*sender, range.clone())),
            }
        }
        let (mut path_votes, mut range_path_votes) = (Vec::new(), Vec::new());
        for (sender, path_vote) in &self.path_votes {
            match path_vote {
                Held::Slot(path_vote) => path_votes.push((*sender, path_vote.clone())),
                Held::Range(range) => range_path_votes.push((*sender, range.clone())),
            }
        }
        self.file(Evidence::VoteDump {
            votes,
            path_votes,
            range_votes,
            range_path_votes,
        });
    }

    fn file(&mut self, evidence: Evidence) {
        if !self.evidence.file(&evidence) {
            return;
        }
        warn!(
            slot = self.slot.get(),
            kind = evidence.kind(),
            culprit = ?evidence.culprit(),
            "misbehavior evidence"
        );
        self.event(PqEvent::Evidence(evidence));
    }

    fn release_chunks(&mut self) {
        if !std::mem::replace(&mut self.released, true) {
            self.command_da(PqDACommand::ReleaseChunks);
        }
    }

    // design §5: an all-⊥ message cast at or after the deadline goes in the
    // runtime's own range. The runtime retransmits that range; the chain
    // still runs (unsent) for the re-pulls of DA it carries
    fn cast_in_range(&mut self, all_bot: bool) -> bool {
        if !(self.bot_in_ranges && all_bot && self.gates.deadline_passed) {
            return false;
        }
        if let Some((generation, gap)) = self.retransmit.arm() {
            self.schedule(gap, PqTimer::Retransmit(generation));
        }
        true
    }

    // a broadcast kept alive until halt or abandonment (§7)
    fn broadcast(&mut self, message: PqMessage) {
        self.send(message.clone());
        if let Some((generation, gap)) = self.retransmit.add(message) {
            self.schedule(gap, PqTimer::Retransmit(generation));
        }
    }

    // one send to every validator, self included; the slot's own
    // retransmission repeats it, so no runtime repeats
    fn send(&mut self, message: PqMessage) {
        let message = PqSlotMessage {
            slot: self.slot,
            message,
        };
        self.outputs
            .push_back(SlotOutput::Send(Outbound::broadcast(message)));
    }

    fn command_da(&mut self, command: PqDACommand) {
        self.outputs
            .push_back(SlotOutput::Local(PqLocalOut::DA(command)));
    }

    fn event(&mut self, event: PqEvent) {
        self.outputs
            .push_back(SlotOutput::Local(PqLocalOut::Event(event)));
    }

    fn schedule(&mut self, delta: TimestampDelta, timer: PqTimer) {
        self.outputs
            .push_back(SlotOutput::ScheduleTimer(delta, timer));
    }
}

// the entries a held vote stands for
fn vote_entries(vote: &HeldVote, k: usize) -> ProposalMap<Entry> {
    match vote {
        Held::Slot(signed) => signed.body.entries.clone(),
        Held::Range(_) => ProposalMap::new(k, |_| Entry::Bot),
    }
}

fn path_vote_entries(path_vote: &HeldPathVote, k: usize) -> ProposalMap<PathEntry> {
    match path_vote {
        Held::Slot(signed) => signed.body.entries.clone(),
        Held::Range(_) => ProposalMap::new(k, |_| PathEntry::Fast(Entry::Bot)),
    }
}
