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

/// Chorus module for managing single-slot consensus state and logic.
use std::{collections::VecDeque, sync::Arc};

use alloy_rlp::{Decodable, Encodable};

#[cfg(any(test, feature = "test-utils"))]
pub use super::fast::FallbackEvidenceForTest;
use super::{
    Outbound, SlotConsensus, SlotOutput, SlotRecipients,
    context::ChorusContext,
    fallback::{
        FallbackCommitQc, MVBAOutput, Metablock, Mvba as _, monad_mvba, monad_mvba::MonadMvba,
    },
    fast::{
        EnterFallbackCert, FallbackTransitionOutcome, FastBlock, FastCommitQc, FastCommitVoteMsg,
        FastPath,
    },
    range::RangeMessage,
    types::{
        EpochHandle, FinalizationPath, Lane, Lanes, NodeCredential, NodeId, ProposalId,
        RepeatUntil, SignatureCollection, SignedProposalHeader, Slot, SlotOutOfBound, SlotScoped,
        TimestampDelta, ValidatorIndex, ValidatorSet,
    },
};
pub use super::{
    context::ChorusConfig,
    fast::{BatchVoteMsg, Entry, FallbackVoteMsg},
};

/// The fallback path's agreement protocol, at the instantiation Chorus runs it
type FallbackState = MonadMvba<Metablock, EnterFallbackCert>;
type FallbackMessage = monad_mvba::MvbaMessage<Metablock, EnterFallbackCert>;
type FallbackTimer = monad_mvba::TimerEvent<Metablock>;

#[derive(derive_more::From, Clone, PartialEq, Eq, Hash, Debug)]
#[non_exhaustive]
pub enum ChorusMessage {
    // vote on proposal deadline (D_s)
    #[from]
    BatchVote(BatchVoteMsg),

    // vote when forming fast block
    #[from]
    FastCommitVote(FastCommitVoteMsg),
    #[from]
    FastBlock(FastBlock),

    // vote on vote deadline (D_s + Delta)
    #[from]
    FallbackVote(FallbackVoteMsg),

    // disseminate on forming fast commit qc
    #[from]
    FastCommitQc(FastCommitQc),

    // disseminate on entering fallback path
    #[from]
    EnterFallbackCert(EnterFallbackCert),

    // the fallback path's own protocol, dispatched into the MVBA
    #[from]
    Fallback(FallbackMessage),
}

impl SlotScoped for ChorusMessage {
    fn slot(&self) -> Slot {
        match self {
            Self::BatchVote(vote) => vote.slot(),
            Self::FastCommitVote(vote) => vote.scope,
            Self::FastBlock(block) => block.slot(),
            Self::FallbackVote(vote) => vote.slot(),
            Self::FastCommitQc(qc) => qc.scope,
            Self::EnterFallbackCert(cert) => cert.scope,
            Self::Fallback(message) => message.slot(),
        }
    }
}

impl ChorusMessage {
    fn validate_lanes(&self, context: &ChorusContext) -> bool {
        match self {
            Self::BatchVote(vote) => vote.validate_lanes(context),
            Self::FastCommitVote(vote) => vote.vote.validate_lanes(context),
            Self::FastBlock(block) => block.validate_lanes(context),
            Self::FallbackVote(vote) => vote.validate_lanes(context),
            Self::FastCommitQc(qc) => qc.verdict.validate_lanes(context),
            Self::EnterFallbackCert(_) => true,
            // the MVBA validates its values against its own context
            Self::Fallback(_) => true,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum TimerEvent {
    // emitted on D_s + Delta
    FallbackTransition,
    // emitted on D_s + 2*Delta
    FallbackDecision,
    // armed by the MVBA, fed straight back to it
    Fallback(FallbackTimer),
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum SlotFinalization {
    Fast {
        qc: FastCommitQc,
    },
    Fallback {
        qc: FallbackCommitQc<<Metablock as super::fallback::Votable>::Entries>,
        block: Metablock,
    },
}

impl SlotFinalization {
    pub fn certificate_message(&self) -> ChorusMessage {
        match self {
            Self::Fast { qc } => ChorusMessage::FastCommitQc(qc.clone()),
            Self::Fallback { qc, .. } => {
                ChorusMessage::Fallback(monad_mvba::MvbaMessage::CommitQc(qc.clone()))
            }
        }
    }

    pub fn path(&self) -> FinalizationPath {
        match self {
            Self::Fast { .. } => FinalizationPath::Fast,
            Self::Fallback { .. } => FinalizationPath::Fallback,
        }
    }

    pub fn sigcol(&self) -> &SignatureCollection {
        match self {
            Self::Fast { qc } => &qc.sigcol,
            Self::Fallback { qc, .. } => &qc.sigcol,
        }
    }

    // the empty outcome of a fast commit: negative in every lane
    fn is_fast_and_empty(&self) -> bool {
        match self {
            Self::Fast { qc } => qc.verdict.is_empty(),
            Self::Fallback { .. } => false,
        }
    }

    pub fn pids(&self) -> Lanes<Option<ProposalId>> {
        let entries = match self {
            Self::Fast { qc } => &qc.verdict.entries,
            Self::Fallback { qc, .. } => &qc.verdict.0,
        };
        entries.as_ref().map(|entry| match entry {
            Entry::Positive(pid) => Some(*pid),
            Entry::Negative => None,
        })
    }
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct ChorusDAEvent {
    pub j: Lane,
    pub event: ProposalDAEvent,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum ProposalDAEvent {
    // a validated proposer-signed header observed (once per pid)
    HeaderSeen(SignedProposalHeader),

    // all our own assigned chunks of the proposal have arrived
    ProposerObligationFulfilled(ProposalId),

    // decode-then-re-encode verified. implies all chunks recoverable
    // from DA.
    Decoded(ProposalId),
    DecodingFailed(ProposalId),
}

// must be non-empty. ordered by total stake on each pid; the voters are
// validators of the slot's epoch
pub type MissingHeaders = Vec<(ProposalId, ValidatorSet)>;

// An effect directed at the DA layer.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ChorusDACommand {
    // release the slot's chunks to peers: relay our owned
    // chunks, held and arriving, and serve chunk recovery requests.
    ReleaseChunks,

    // validators that decoded the proposal under j, so they can serve our own
    // chunks
    AddDecodedHolders {
        j: Lane,
        pid: ProposalId,
        holders: ValidatorSet,
    },

    // the committed entry under j. None when it needs no data
    PinFinal {
        j: Lane,
        pid: Option<ProposalId>,
    },

    PullHeader {
        j: Lane,
        missing: MissingHeaders,
    },

    // an unseen header from a peer's fallback entry
    IngestProposalHeader {
        sender: ValidatorIndex,
        header: SignedProposalHeader,
    },
}

// An effect of a slot instance on a local component.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ChorusLocalOut {
    DA(ChorusDACommand),

    // The first vote of a validator for a lane arrived. Its signature is not
    // checked.
    VoteReceived {
        voter: ValidatorIndex,
        lane: Lane,
        entry: Entry,
    },
}

/// The single-slot MCP consensus algorithm from the paper.
///
/// An instance that does not participate (the slot is not open) declines
/// the slot at its deadline. Declined, it takes in every message and
/// availability event, but only acts on the empty outcome: it votes
/// negative for every proposer, commit-votes and broadcasts only an
/// all-negative fast block, and finalizes only on an all-negative fast
/// commit certificate. Everything else waits for `participate`: a positive
/// finalization is held, and there is no fallback step.
pub struct Chorus {
    context: Arc<ChorusContext>,

    fast: FastPath,
    /// memory is unbounded until this validator proposes into it: the MVBA
    /// buffers what arrives without entering views or garbage-collecting. I
    /// have a proposal to conditionally start fallback without self propose
    fallback: FallbackState,
    outputs: VecDeque<SlotOutput<Chorus>>,

    // Decided but slot not yet closed, ignore all subsequent messages
    // and timer events.
    decided: bool,
    // the slot is open
    participating: bool,
    // the deadline was handled, as a vote or a decline
    deadline_passed: bool,
    // declined by the own range vote, without a per-slot vote
    range_declined: bool,
    // Not participating: a finalization other than the empty fast commit,
    // finalized on participation. The first one wins; they agree.
    held_finalization: Option<SlotFinalization>,
    // Not participating: a peer's enter-fallback certificate, acted on at
    // participation.
    held_enter_fallback_cert: Option<EnterFallbackCert>,
    // FallbackDecisionDelayElapsed fires without enough evidence, for log throttling
    fallback_waits: u32,
    // FallbackTransitionTimeout fires without 2f+1 admitted votes, for log throttling
    transition_waits: u32,
}

impl SlotConsensus for Chorus {
    type Config = ChorusConfig;
    type Context = ChorusContext;
    type Message = ChorusMessage;
    type Timer = TimerEvent;
    type OptimisticCommitData = FastBlock;
    type FinalizationData = SlotFinalization;
    type LocalIn = ChorusDAEvent;
    type LocalOut = ChorusLocalOut;

    fn context_at(
        config: &ChorusConfig,
        slot: Slot,
        epoch_handle: &EpochHandle,
    ) -> Result<ChorusContext, SlotOutOfBound> {
        config.at_slot(slot, epoch_handle)
    }

    fn new(context: ChorusContext) -> Self {
        let context = Arc::new(context);
        let fast = FastPath::new(context.clone());
        let fallback = FallbackState::new(context.clone());

        Self {
            context,
            fast,
            fallback,
            outputs: Default::default(),
            decided: false,
            participating: false,
            deadline_passed: false,
            range_declined: false,
            held_finalization: None,
            held_enter_fallback_cert: None,
            fallback_waits: 0,
            transition_waits: 0,
        }
    }

    fn poll(&mut self) -> Option<SlotOutput<Self>> {
        self.outputs.pop_front()
    }

    fn handle_input(&mut self, event: ChorusDAEvent) {
        if self.decided {
            return;
        }
        if let Some(fast_block) = self.fast.handle_da_event(event) {
            self.commit_fast_block(fast_block);
        }

        self.drain_da_commands();
    }

    fn handle_message(&mut self, author: NodeId, message: Self::Message) {
        use monad_mcp_common::spec::ValidatorData as _;

        debug_assert_eq!(message.slot(), self.context.slot);

        // the one place a sender becomes a validator index: everything below
        // addresses validators by index
        let Some(author) = self.context.validators().index_of(&author) else {
            return;
        };
        if self.decided || !message.validate_lanes(&self.context) {
            return;
        }

        match message {
            ChorusMessage::BatchVote(batch_vote_msg) => {
                self.report_votes(author, &batch_vote_msg);
                if let Some(fast_block) = self.fast.handle_batch_vote(author, batch_vote_msg) {
                    self.commit_fast_block(fast_block);
                }
            }
            ChorusMessage::FastCommitVote(fast_commit_vote) => {
                if let Some(fast_qc) = self.fast.handle_commit_vote(author, fast_commit_vote) {
                    self.finalize_fast(fast_qc);
                }
            }

            ChorusMessage::FastBlock(fast_block) => {
                if let Some(fast_block) = self.fast.handle_fast_block(fast_block) {
                    self.commit_fast_block(fast_block);
                }
            }

            ChorusMessage::FallbackVote(fallback_vote_msg) => {
                self.fast.handle_fallback_vote(author, fallback_vote_msg);
            }
            ChorusMessage::FastCommitQc(qc) => {
                if !self.fast.fast_commit_qc_is_valid(&qc) {
                    return;
                }
                self.finalize_fast(qc);
            }
            ChorusMessage::EnterFallbackCert(cert) => {
                self.handle_enter_fallback_cert(cert);
            }

            ChorusMessage::Fallback(message) => {
                self.fallback.handle_message(author, message);
                self.drain_fallback();
            }
        }

        self.drain_da_commands();
    }

    fn participate(&mut self, late_by: TimestampDelta) {
        if self.participating {
            return;
        }
        // opened after a deadline that was not handled: it declined at the
        // deadline, as far as anyone can tell
        if !self.deadline_passed && late_by > TimestampDelta::ZERO {
            self.handle_deadline();
        }

        self.participating = true;
        // The fast path's phase moves to the commit vote with the block it
        // returns, so every path below acts on it.
        let fast_block = self.fast.participate();
        if self.decided {
            // finalized while declined: participating sends nothing (§2.5),
            // and a decided instance holds no fast block with a positive
            // entry (one would contradict the empty commit certificate)
            self.drain_da_commands();
            return;
        }
        if self.deadline_passed {
            // participating after a decline: the fallback timer stays
            // relative to the deadline
            let transition = self.context.delta.saturating_sub(late_by);
            self.schedule_timer(transition, TimerEvent::FallbackTransition);
        }

        // What was held for participation, also before the deadline: peers'
        // votes or certificates can arrive before this validator's deadline.
        if let Some(finalization) = self.held_finalization.take() {
            match finalization {
                SlotFinalization::Fast { qc } => self.finalize_fast(qc),
                finalization => self.finalize(finalization),
            }
        } else if let Some(fast_block) = fast_block {
            self.commit_fast_block(fast_block);
        }
        if let Some(cert) = self.held_enter_fallback_cert.take()
            && !self.decided
        {
            self.handle_enter_fallback_cert(cert);
        }

        self.drain_da_commands();
    }

    fn handle_deadline(&mut self) {
        if self.decided || self.deadline_passed {
            return;
        }
        self.deadline_passed = true;

        if self.participating {
            self.schedule_timer(self.context.delta, TimerEvent::FallbackTransition);
        }

        if let Some(batch_vote) = self.fast.on_deadline() {
            let slot = self.context.slot;
            match self.participating {
                true => {
                    tracing::debug!(?slot, votes = %batch_vote.shape(), "deadline reached, batch vote cast")
                }
                false => tracing::debug!(?slot, "slot declined, negative vote cast"),
            }
            self.broadcast(batch_vote);
        }

        self.drain_da_commands();
    }

    fn handle_timer(&mut self, event: Self::Timer) {
        // a declined slot has no fallback step
        if !self.participating
            && matches!(
                event,
                TimerEvent::FallbackTransition | TimerEvent::FallbackDecision
            )
        {
            return;
        }

        match event {
            // D_s + Delta, then every Delta if there is not enough votes yet
            TimerEvent::FallbackTransition => {
                let outcome = self.fast.try_fallback_transition();
                self.drain_da_commands();
                match outcome {
                    FallbackTransitionOutcome::Waiting => {
                        self.transition_waits += 1;
                        if self.transition_waits.is_power_of_two() {
                            let (admitted, waiting_on_header) = self.fast.vote_admission_state();
                            tracing::debug!(
                                slot = ?self.context.slot,
                                waits = self.transition_waits,
                                ?admitted,
                                ?waiting_on_header,
                                "D+delta: fewer than 2f+1 votes or an unresolved entry, waiting"
                            );
                        }
                        // wait for more votes and chunks to arrive
                        self.schedule_timer(self.context.delta, TimerEvent::FallbackTransition);
                    }

                    FallbackTransitionOutcome::FallbackVote(fallback_vote) => {
                        tracing::debug!(slot = ?self.context.slot, "no fast block by D+delta, fallback vote cast");
                        self.broadcast(fallback_vote);
                        self.schedule_timer(self.context.delta, TimerEvent::FallbackDecision);
                    }

                    FallbackTransitionOutcome::AlreadyVoted => {
                        tracing::debug!(
                            slot = ?self.context.slot,
                            commit_voters = self.fast.commit_voter_count(),
                            "D+delta: fast commit vote already cast, awaiting commit qc"
                        );
                        self.schedule_timer(self.context.delta, TimerEvent::FallbackDecision);
                    }
                }
            }

            // >=D + 2Delta, and every Delta if enter fallback cert is not formed yet
            TimerEvent::FallbackDecision => match self.fast.on_fallback_deadline() {
                None => {
                    // no EnterFallbackCert yet, wait for more votes to arrive
                    self.fallback_waits += 1;
                    if self.fallback_waits.is_power_of_two() {
                        let (voters, uncertified) = self.fast.fallback_wait_state();
                        tracing::debug!(
                            slot = ?self.context.slot,
                            waits = self.fallback_waits,
                            enter_fallback_voters = ?voters,
                            ?uncertified,
                            "fallback entry blocked, waiting for evidence"
                        );
                    }
                    // todo: maybe rebroadcast fallback vote?
                    self.schedule_timer(self.context.delta, TimerEvent::FallbackDecision);
                }
                Some((cert, block)) => {
                    // we formed the fallback certificate locally; disseminate
                    // it so lagging validators can enter without re-deriving it.
                    if let Some(cert) = &cert {
                        self.broadcast(cert.clone());
                    }
                    self.enter_fallback(cert, block);
                }
            },
            TimerEvent::Fallback(event) => {
                self.fallback.handle_timer(event);
                self.drain_fallback();
            }
        }

        self.drain_da_commands();
    }

    // the vote is cast, as the phase records, but not sent: the own range
    // vote, fed in after, is the vote
    fn handle_covered_deadline(&mut self) {
        if self.decided || self.deadline_passed || self.participating {
            self.handle_deadline();
            return;
        }
        self.deadline_passed = true;
        self.range_declined = true;
        let _covered = self.fast.on_deadline();
        tracing::debug!(slot = ?self.context.slot, "slot declined by a range vote");
        self.drain_da_commands();
    }

    fn range_credential(config: &ChorusConfig) -> Option<&NodeCredential> {
        Some(&config.credential)
    }

    fn committed_empty(&self) -> bool {
        self.fast.committed_empty()
    }

    // A range message stands for per-slot votes and certificates of this
    // slot: a range vote for the `⊥` vote at each lane, a range commit for
    // the empty commit vote, a certificate for the all-`⊥` fast block or the
    // empty commit certificate. The runtime verified it; the per-slot forms
    // are built only where every signature holds the slot.
    fn handle_range(&mut self, author: NodeId, message: &RangeMessage) {
        use monad_mcp_common::spec::ValidatorData as _;

        let Some(author) = self.context.validators().index_of(&author) else {
            return;
        };
        let slot = self.context.slot;
        if self.decided || !message.range().contains(slot) {
            return;
        }
        let num_lanes = self.context.num_lanes();

        match message {
            RangeMessage::Vote(vote) => {
                for lane in self.fast.lanes().collect::<Vec<_>>() {
                    if !self.fast.has_vote(lane, author) {
                        let entry = Entry::Negative;
                        let received = ChorusLocalOut::VoteReceived {
                            voter: author,
                            lane,
                            entry,
                        };
                        self.push(SlotOutput::Local(received));
                    }
                }
                if let Some(fast_block) = self.fast.handle_range_vote(author, vote) {
                    self.commit_fast_block(fast_block);
                }
            }
            RangeMessage::Commit(commit) => {
                if author == self.context.self_index {
                    self.fast.adopt_range_commit();
                }
                // each extension of a range comes here; the first vote stays
                if !self.fast.has_commit_vote(author)
                    && let Some(vote) = commit.commit_vote(slot, num_lanes)
                    && let Some(qc) = self.fast.handle_verified_commit_vote(author, vote)
                {
                    self.finalize_fast(qc);
                }
            }
            RangeMessage::FastBlock(block) => {
                if let Some(fast_block) = block.fast_block_at(slot, num_lanes)
                    && let Some(fast_block) = self.fast.handle_verified_fast_block(fast_block)
                {
                    self.commit_fast_block(fast_block);
                }
            }
            RangeMessage::CommitQc(qc) => {
                if let Some(qc) = qc.commit_qc_at(slot, num_lanes) {
                    self.finalize_fast(qc);
                }
            }
        }

        self.drain_da_commands();
    }

    fn empty_finalization(qc: FastCommitQc) -> Option<SlotFinalization> {
        qc.verdict
            .is_empty()
            .then_some(SlotFinalization::Fast { qc })
    }
}

impl Chorus {
    // A peer certified that 2f+1 validators entered fallback. Enter too,
    // building our block from local evidence. If we don't have enough
    // evidence, we will resort to retry mechanism in FallbackDeadline. An
    // unsolicited certificate is checked before it is acted on: entering the
    // fallback path on a forged one would leave this validator alone in an
    // MVBA nobody else runs.
    //
    // TODO: the retry re-derives the cert from our own vote pool and this one
    // is dropped; if the votes never arrive we hold a valid cert yet never
    // enter. Keep it for the deadline path.
    fn handle_enter_fallback_cert(&mut self, cert: EnterFallbackCert) {
        if !self.fast.enter_fallback_cert_is_valid(&cert) {
            return;
        }
        if !self.participating {
            self.held_enter_fallback_cert.get_or_insert(cert);
            return;
        }

        match self.fast.try_build_fallback_block() {
            Some(block) => {
                self.enter_fallback(Some(cert), block);
            }
            None => {
                let (_, uncertified) = self.fast.fallback_wait_state();
                tracing::debug!(slot = ?self.context.slot, ?uncertified, "peer enter-fallback cert held, evidence incomplete");
            }
        }
    }

    // speculatively commit a newly completed fast block, cast our
    // commit vote, and disseminate the block for peers to adopt
    fn commit_fast_block(&mut self, fast_block: FastBlock) {
        tracing::debug!(slot = ?self.context.slot, "fast block formed, commit vote cast");
        let commit_vote = fast_block.commit_vote(&self.context);
        self.push(SlotOutput::CommitOptimistic(fast_block.clone()));
        // a slot declined by the own range vote commits empty by the own
        // range commit, which the runtime extends over it (committed_empty)
        if !(self.range_declined && !self.participating && fast_block.is_empty()) {
            self.broadcast(commit_vote);
        }
        self.broadcast(fast_block);
    }

    // A decided slot drops its messages, so a late peer finalizes from the
    // repeats of the certificate.
    fn finalize_fast(&mut self, qc: FastCommitQc) {
        if !self.participating && !qc.verdict.is_empty() {
            self.hold(SlotFinalization::Fast { qc });
            return;
        }
        let certificate = Outbound::broadcast(qc.clone().into());
        let certificate = certificate.repeat_until(RepeatUntil::CapAdvanced(self.context.slot));
        self.send(certificate);
        self.finalize(SlotFinalization::Fast { qc });
    }

    fn pin_final(&mut self, finalization: &SlotFinalization) {
        for (j, pid) in finalization.pids().into_indexed_iter() {
            self.command_da(ChorusDACommand::PinFinal { j, pid });
        }

        let SlotFinalization::Fallback { block, .. } = finalization else {
            return;
        };
        for (j, cert) in block.certified_entries().into_indexed_iter() {
            let Some((pid, holders)) = cert.decoded_holders(self.context.validators()) else {
                continue;
            };
            self.command_da(ChorusDACommand::AddDecodedHolders { j, pid, holders });
        }
    }

    fn drain_da_commands(&mut self) {
        while let Some(command) = self.fast.next_da_command() {
            self.command_da(command);
        }
    }

    fn command_da(&mut self, command: ChorusDACommand) {
        self.push(SlotOutput::Local(ChorusLocalOut::DA(command)));
    }

    // A repeat of a vote is no news for a local component.
    fn report_votes(&mut self, voter: ValidatorIndex, vote: &BatchVoteMsg) {
        for (lane, entry) in vote.entries() {
            if self.fast.has_vote(lane, voter) {
                continue;
            }
            let entry = entry.clone();
            let received = ChorusLocalOut::VoteReceived { voter, lane, entry };
            self.push(SlotOutput::Local(received));
        }
    }

    // helpers mostly for documentation purpose
    fn broadcast(&mut self, msg: impl Into<ChorusMessage>) {
        self.send(Outbound::broadcast(msg.into()));
    }

    // A message of the slot without a rule is repeated until the slot commits.
    fn send(&mut self, outbound: Outbound<ChorusMessage, SlotRecipients>) {
        let outbound = outbound.repeat_until(RepeatUntil::Commit(self.context.slot));
        self.push(SlotOutput::Send(outbound));
    }

    fn schedule_timer(&mut self, delta: TimestampDelta, event: TimerEvent) {
        self.push(SlotOutput::ScheduleTimer(delta, event));
    }

    fn finalize(&mut self, cert: SlotFinalization) {
        // TODO: introduce fast path handling of fallback commit
        if self.decided {
            // idempotent
            return;
        }
        if !self.participating && !cert.is_fast_and_empty() {
            self.hold(cert);
            return;
        }

        self.pin_final(&cert);

        self.decided = true;
        self.fallback.abandon();
        self.push(SlotOutput::Finalize(cert));
    }

    fn hold(&mut self, cert: SlotFinalization) {
        if self.held_finalization.is_none() {
            tracing::debug!(slot = ?self.context.slot, path = ?cert.path(), "finalization held until the slot opens");
        }
        self.held_finalization.get_or_insert(cert);
    }

    /// `propose` is idempotent, so a second certificate changes nothing.
    /// A fast metablock needs no certificate.
    fn enter_fallback(&mut self, cert: Option<EnterFallbackCert>, block: Metablock) {
        self.fallback.propose(block, cert);
        self.drain_fallback();
    }

    /// The MVBA arms its own timers and asks for its own sends; this layer only
    /// converts them, and finalizes once a commit certificate is complete.
    ///
    /// Not participating, the MVBA still takes in its messages, to have them
    /// at participation, but nothing it asks to send leaves (Quiescence,
    /// §2.2): a declined validator sends only messages of the empty outcome.
    /// Without an input, what it would send are answers to block requests and
    /// its own block requests; peers repeat theirs, and its own are asked
    /// again on its retransmit timer.
    fn drain_fallback(&mut self) {
        // drained first: finalize -> abandon clears the MVBA's output queue,
        // which holds the decide-broadcast certificate
        while let Some(output) = self.fallback.poll() {
            match output {
                MVBAOutput::Send(_) if !self.participating => {
                    tracing::trace!(slot = ?self.context.slot, "mvba send withheld, not participating");
                }
                MVBAOutput::Send(outbound) => self.send(outbound.map(Into::into)),
                MVBAOutput::ScheduleTimer {
                    duration,
                    timer_event,
                } => self.schedule_timer(duration, TimerEvent::Fallback(timer_event)),
            }
        }

        if let Some(qc) = self.fallback.decision_proof()
            && let Some(block) = self.fallback.decision()
        {
            let finalization = SlotFinalization::Fallback {
                qc: qc.clone(),
                block: block.clone(),
            };
            self.finalize(finalization);
        }
    }

    fn push(&mut self, out: SlotOutput<Chorus>) {
        self.outputs.push_back(out);
    }
}

impl Encodable for ChorusMessage {
    fn encode(&self, out: &mut dyn bytes::BufMut) {
        match self {
            Self::BatchVote(message) => {
                let fields: [&dyn Encodable; 2] = [&1u8, message];
                alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
            }
            Self::FastCommitVote(message) => {
                let fields: [&dyn Encodable; 2] = [&2u8, message];
                alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
            }
            Self::FastBlock(message) => {
                let fields: [&dyn Encodable; 2] = [&3u8, message];
                alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
            }
            Self::FallbackVote(message) => {
                let fields: [&dyn Encodable; 2] = [&4u8, message];
                alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
            }
            Self::FastCommitQc(message) => {
                let fields: [&dyn Encodable; 2] = [&5u8, message];
                alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
            }
            Self::EnterFallbackCert(message) => {
                let fields: [&dyn Encodable; 2] = [&6u8, message];
                alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
            }
            Self::Fallback(message) => {
                let fields: [&dyn Encodable; 2] = [&7u8, message];
                alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
            }
        }
    }

    fn length(&self) -> usize {
        match self {
            Self::BatchVote(message) => {
                let fields: [&dyn Encodable; 2] = [&1u8, message];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
            Self::FastCommitVote(message) => {
                let fields: [&dyn Encodable; 2] = [&2u8, message];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
            Self::FastBlock(message) => {
                let fields: [&dyn Encodable; 2] = [&3u8, message];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
            Self::FallbackVote(message) => {
                let fields: [&dyn Encodable; 2] = [&4u8, message];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
            Self::FastCommitQc(message) => {
                let fields: [&dyn Encodable; 2] = [&5u8, message];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
            Self::EnterFallbackCert(message) => {
                let fields: [&dyn Encodable; 2] = [&6u8, message];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
            Self::Fallback(message) => {
                let fields: [&dyn Encodable; 2] = [&7u8, message];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
        }
    }
}

impl Decodable for ChorusMessage {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let result = match <u8 as Decodable>::decode(&mut payload)? {
            1 => Self::BatchVote(<BatchVoteMsg as Decodable>::decode(&mut payload)?),
            2 => Self::FastCommitVote(<FastCommitVoteMsg as Decodable>::decode(&mut payload)?),
            3 => Self::FastBlock(<FastBlock as Decodable>::decode(&mut payload)?),
            4 => Self::FallbackVote(<FallbackVoteMsg as Decodable>::decode(&mut payload)?),
            5 => Self::FastCommitQc(<FastCommitQc as Decodable>::decode(&mut payload)?),
            6 => Self::EnterFallbackCert(<EnterFallbackCert as Decodable>::decode(&mut payload)?),
            7 => Self::Fallback(<FallbackMessage as Decodable>::decode(&mut payload)?),
            _ => return Err(alloy_rlp::Error::Custom("unknown Message tag")),
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{
        super::{
            super::test_utils::{
                accept_dummy_signature, chorus_context, chorus_context_with, dummy_index,
                dummy_signature,
            },
            fast::FastCommitVote,
            types::{NodeId, Slot, ValidatorData, VoteMsg, VotePool},
        },
        *,
    };
    use crate::{
        env::stub::{EncodingScheme, MerkleHash, MerkleRoot, ProposalHeader},
        spec::ProposalHeader as _,
    };

    #[test]
    fn deadline_releases_chunks() {
        let mut chorus = Chorus::new(chorus_context(0, Slot(1), 2));

        chorus.participate(TimestampDelta::ZERO);
        chorus.handle_deadline();

        let mut commands = Vec::new();
        while let Some(output) = chorus.poll() {
            if let SlotOutput::Local(ChorusLocalOut::DA(command)) = output {
                commands.push(command);
            }
        }

        // nothing is available, so the all-negative vote pins no proposal
        assert_eq!(commands, vec![ChorusDACommand::ReleaseChunks]);
    }

    #[test]
    fn a_message_from_a_non_validator_is_dropped() {
        let mut voter = Chorus::new(chorus_context(0, Slot(1), 1));
        voter.handle_deadline();
        let batch_vote = std::iter::from_fn(|| voter.poll())
            .find_map(|output| match output {
                SlotOutput::Send(Outbound {
                    message: message @ ChorusMessage::BatchVote(_),
                    ..
                }) => Some(message),
                _ => None,
            })
            .expect("the deadline casts a batch vote");

        let mut chorus = Chorus::new(chorus_context(0, Slot(1), 1));
        let stranger = NodeId::dummy(99);
        chorus.handle_message(stranger, batch_vote);
        let outputs: Vec<_> = std::iter::from_fn(|| chorus.poll()).collect();
        assert!(outputs.is_empty());
    }

    // the instance of dummy validator `id` among 4, where validator 0
    // proposes at the only lane
    fn instance(id: u64) -> Chorus {
        let mut chorus = Chorus::new(chorus_context(id, Slot(1), 1));
        chorus.participate(TimestampDelta::ZERO);
        chorus
    }

    // the batch vote that the instance casts at its deadline
    fn batch_vote(instance: &mut Chorus) -> ChorusMessage {
        instance.handle_deadline();
        while let Some(output) = instance.poll() {
            if let SlotOutput::Send(outbound) = output
                && matches!(outbound.message, ChorusMessage::BatchVote(_))
            {
                return outbound.message;
            }
        }
        panic!("the deadline casts a batch vote");
    }

    fn votes_received(instance: &mut Chorus) -> Vec<ChorusLocalOut> {
        let mut received = Vec::new();
        while let Some(output) = instance.poll() {
            if let SlotOutput::Local(out @ ChorusLocalOut::VoteReceived { .. }) = output {
                received.push(out);
            }
        }
        received
    }

    #[test]
    fn the_first_vote_of_each_validator_for_a_lane_is_reported() {
        let vote = batch_vote(&mut instance(1));
        let from = |id| ChorusLocalOut::VoteReceived {
            voter: dummy_index(NodeId::dummy(id)),
            lane: Lane::new_unchecked(0),
            entry: Entry::Negative,
        };

        // a repeat of a vote is not a second vote
        let mut chorus = instance(0);
        chorus.handle_message(NodeId::dummy(1), vote.clone());
        assert_eq!(votes_received(&mut chorus), vec![from(1)]);
        chorus.handle_message(NodeId::dummy(1), vote);
        assert!(votes_received(&mut chorus).is_empty());

        // its own vote comes back through the network, and is a vote as any
        let own = batch_vote(&mut chorus);
        chorus.handle_message(NodeId::dummy(0), own);
        assert_eq!(votes_received(&mut chorus), vec![from(0)]);
    }

    #[test]
    fn commit_certificate_pins_before_finalizing() {
        let mut chorus = instance(1);

        // a commit qc on an undecoded proposal, signed by validators 0, 2, 3
        let header = ProposalHeader {
            root: MerkleRoot(MerkleHash([1; 20])),
            scheme: EncodingScheme::dummy(Slot(1)),
        };
        let pid = header.pid();
        let entries = Lanes::new(1, |_| Entry::Positive(pid));
        let mut pool = VotePool::new(Slot(1), Arc::new(ValidatorData::dummy(4)));
        for index in [0, 2, 3] {
            let voter = NodeId::dummy(index);
            let vote = FastCommitVote {
                entries: entries.clone(),
            };
            pool.add_vote(
                dummy_index(voter),
                VoteMsg::new_signed(Slot(1), vote, &voter.keypair()),
            );
        }
        let qc = pool
            .tally()
            .strong_qc()
            .expect("three of four votes form a commit qc");
        chorus.handle_message(NodeId::dummy(0), ChorusMessage::FastCommitQc(qc));

        // the pin is emitted before the finalization that closes the slot
        let mut order = Vec::new();
        let mut pins = Vec::new();
        while let Some(output) = chorus.poll() {
            match output {
                SlotOutput::Local(ChorusLocalOut::DA(
                    command @ ChorusDACommand::PinFinal { .. },
                )) => {
                    order.push("pin");
                    pins.push(command);
                }
                SlotOutput::Finalize(_) => order.push("finalize"),
                _ => {}
            }
        }
        assert_eq!(order, ["pin", "finalize"]);
        let pinned = ChorusDACommand::PinFinal {
            j: Lane::new_unchecked(0),
            pid: Some(pid),
        };
        assert_eq!(pins, [pinned]);
    }

    fn scheduled_timers(chorus: &mut Chorus) -> Vec<TimerEvent> {
        let mut timers = Vec::new();
        while let Some(output) = chorus.poll() {
            if let SlotOutput::ScheduleTimer(_, timer) = output {
                timers.push(timer);
            }
        }
        timers
    }

    // a D+delta fire short of votes re-arms only itself; the fire that
    // settles D+delta arms D+2delta, once
    #[test]
    fn a_delayed_transition_arms_the_decision_timer_once() {
        let mut chorus = instance(0);

        chorus.handle_deadline();
        assert_eq!(
            scheduled_timers(&mut chorus),
            vec![TimerEvent::FallbackTransition]
        );

        for _ in 0..3 {
            chorus.handle_timer(TimerEvent::FallbackTransition);
        }
        assert_eq!(
            scheduled_timers(&mut chorus),
            vec![TimerEvent::FallbackTransition; 3]
        );

        // three all-negative votes form a fast block, so the next fire
        // finds the commit vote already cast
        for id in 1..4 {
            let voter = NodeId::dummy(id);
            let mut fast = FastPath::new(Arc::new(chorus_context(id, Slot(1), 1)));
            let vote = fast.on_deadline().expect("the first deadline casts a vote");
            chorus.handle_message(voter, ChorusMessage::BatchVote(vote));
        }
        chorus.handle_timer(TimerEvent::FallbackTransition);
        assert_eq!(
            scheduled_timers(&mut chorus),
            vec![TimerEvent::FallbackDecision]
        );
    }

    // ---- a declined slot ----

    const DELTA: TimestampDelta = TimestampDelta::from_millis(100);

    // signed by validator 0, the proposer of the only lane
    fn header() -> SignedProposalHeader {
        SignedProposalHeader {
            header: ProposalHeader {
                root: MerkleRoot(MerkleHash([1; 20])),
                scheme: EncodingScheme::dummy(Slot(1)),
            },
            sig: dummy_signature(NodeId::dummy(0)),
        }
    }

    fn pid() -> ProposalId {
        header().pid()
    }

    // validator `id`, for whom the proposal of the only lane is decoded
    fn instance_with_proposal(id: u64) -> Chorus {
        let context = chorus_context_with(id, Slot(1), 1, accept_dummy_signature());
        let mut chorus = Chorus::new(context);
        let j = Lane::new_unchecked(0);
        chorus.handle_input(ChorusDAEvent {
            j,
            event: ProposalDAEvent::HeaderSeen(header()),
        });
        chorus.handle_input(ChorusDAEvent {
            j,
            event: ProposalDAEvent::Decoded(pid()),
        });
        drain(&mut chorus);
        chorus
    }

    fn drain(chorus: &mut Chorus) -> Vec<SlotOutput<Chorus>> {
        std::iter::from_fn(|| chorus.poll()).collect()
    }

    fn sent(outputs: &[SlotOutput<Chorus>]) -> Vec<&ChorusMessage> {
        let sent = outputs.iter().filter_map(|output| match output {
            SlotOutput::Send(outbound) => Some(&outbound.message),
            _ => None,
        });
        sent.collect()
    }

    fn timers(outputs: &[SlotOutput<Chorus>]) -> Vec<(TimestampDelta, TimerEvent)> {
        let timers = outputs.iter().filter_map(|output| match output {
            SlotOutput::ScheduleTimer(delta, timer) => Some((*delta, timer.clone())),
            _ => None,
        });
        timers.collect()
    }

    fn finalized(outputs: &[SlotOutput<Chorus>]) -> bool {
        let mut outputs = outputs.iter();
        outputs.any(|output| matches!(output, SlotOutput::Finalize(_)))
    }

    fn released_chunks(outputs: &[SlotOutput<Chorus>]) -> bool {
        let release = ChorusLocalOut::DA(ChorusDACommand::ReleaseChunks);
        let mut outputs = outputs.iter();
        outputs.any(|output| matches!(output, SlotOutput::Local(out) if *out == release))
    }

    fn batch_vote_entries(outputs: &[SlotOutput<Chorus>]) -> Vec<Entry> {
        let vote = sent(outputs).into_iter().find_map(|message| match message {
            ChorusMessage::BatchVote(vote) => Some(vote),
            _ => None,
        });
        let vote = vote.expect("a batch vote");
        vote.entries().map(|(_, entry)| entry.clone()).collect()
    }

    // a fast commit qc on `entry` in the only lane, by validators 0, 2, 3
    fn commit_qc(entry: Entry) -> FastCommitQc {
        let entries = Lanes::new(1, |_| entry.clone());
        let mut pool = VotePool::new(Slot(1), Arc::new(ValidatorData::dummy(4)));
        for index in [0, 2, 3] {
            let voter = NodeId::dummy(index);
            let vote = FastCommitVote {
                entries: entries.clone(),
            };
            pool.add_vote(
                dummy_index(voter),
                VoteMsg::new_signed(Slot(1), vote, &voter.keypair()),
            );
        }
        pool.tally().strong_qc().expect("three of four votes")
    }

    // the positive batch vote of validator `id`, who participates
    fn positive_vote(id: u64) -> ChorusMessage {
        let mut voter = instance_with_proposal(id);
        voter.participate(TimestampDelta::ZERO);
        voter.handle_deadline();
        let outputs = drain(&mut voter);
        assert_eq!(batch_vote_entries(&outputs), [Entry::Positive(pid())]);
        let vote = sent(&outputs)
            .into_iter()
            .find(|message| matches!(message, ChorusMessage::BatchVote(_)));
        vote.expect("a batch vote").clone()
    }

    #[test]
    fn a_declined_slot_votes_negative_and_arms_no_timer() {
        let mut chorus = instance_with_proposal(1);

        chorus.handle_deadline();
        let outputs = drain(&mut chorus);
        // the proposal is decoded, but declining records nothing
        assert_eq!(batch_vote_entries(&outputs), [Entry::Negative]);
        assert!(timers(&outputs).is_empty());
        assert!(!released_chunks(&outputs));

        // a second deadline does nothing
        chorus.handle_deadline();
        assert!(drain(&mut chorus).is_empty());

        // a declined slot has no fallback step
        chorus.handle_timer(TimerEvent::FallbackTransition);
        chorus.handle_timer(TimerEvent::FallbackDecision);
        assert!(drain(&mut chorus).is_empty());
    }

    #[test]
    fn a_declined_slot_commit_votes_an_empty_fast_block() {
        let mut declined = Chorus::new(chorus_context(1, Slot(1), 1));
        declined.handle_deadline();
        drain(&mut declined);

        for id in [0, 2, 3] {
            let vote = batch_vote(&mut instance(id));
            declined.handle_message(NodeId::dummy(id), vote);
        }
        let outputs = drain(&mut declined);
        let sent = sent(&outputs);
        assert!(
            sent.iter()
                .any(|m| matches!(m, ChorusMessage::FastCommitVote(_)))
        );
        assert!(
            sent.iter()
                .any(|m| matches!(m, ChorusMessage::FastBlock(_)))
        );
    }

    #[test]
    fn a_declined_slot_finalizes_on_an_empty_fast_commit_qc() {
        let mut chorus = Chorus::new(chorus_context(1, Slot(1), 1));
        chorus.handle_deadline();
        drain(&mut chorus);

        let qc = commit_qc(Entry::Negative);
        chorus.handle_message(NodeId::dummy(0), ChorusMessage::FastCommitQc(qc.clone()));
        let outputs = drain(&mut chorus);
        assert!(finalized(&outputs));
        // and passes the certificate on
        assert_eq!(sent(&outputs), [&ChorusMessage::FastCommitQc(qc)]);
    }

    #[test]
    fn a_positive_commit_qc_is_held_and_finalized_on_participation() {
        let mut chorus = instance_with_proposal(1);
        chorus.handle_deadline();
        drain(&mut chorus);

        let qc = commit_qc(Entry::Positive(pid()));
        chorus.handle_message(NodeId::dummy(0), ChorusMessage::FastCommitQc(qc.clone()));
        let outputs = drain(&mut chorus);
        assert!(!finalized(&outputs));
        assert!(sent(&outputs).is_empty());

        chorus.participate(TimestampDelta::from_millis(30));
        let outputs = drain(&mut chorus);
        assert!(finalized(&outputs));
        assert!(sent(&outputs).contains(&&ChorusMessage::FastCommitQc(qc)));
    }

    #[test]
    fn a_positive_fast_block_is_commit_voted_only_after_participation() {
        let mut chorus = instance_with_proposal(1);
        chorus.handle_deadline();
        drain(&mut chorus);

        for id in [0, 2, 3] {
            chorus.handle_message(NodeId::dummy(id), positive_vote(id));
        }
        let outputs = drain(&mut chorus);
        let commit_vote = |m: &&ChorusMessage| matches!(m, ChorusMessage::FastCommitVote(_));
        assert!(!sent(&outputs).iter().any(commit_vote));
        assert!(
            !sent(&outputs)
                .iter()
                .any(|m| matches!(m, ChorusMessage::FastBlock(_)))
        );

        chorus.participate(TimestampDelta::from_millis(30));
        let outputs = drain(&mut chorus);
        assert!(sent(&outputs).iter().any(commit_vote));
        assert!(
            sent(&outputs)
                .iter()
                .any(|m| matches!(m, ChorusMessage::FastBlock(_)))
        );
        let optimistic =
            |output: &SlotOutput<Chorus>| matches!(output, SlotOutput::CommitOptimistic(_));
        assert!(outputs.iter().any(optimistic));
    }

    #[test]
    fn participating_after_a_decline_arms_the_transition_relative_to_the_deadline() {
        let mut chorus = instance_with_proposal(1);
        chorus.handle_deadline();
        drain(&mut chorus);

        let late_by = TimestampDelta::from_millis(30);
        chorus.participate(late_by);
        let outputs = drain(&mut chorus);
        assert_eq!(
            timers(&outputs),
            [(
                DELTA.saturating_sub(late_by),
                TimerEvent::FallbackTransition
            )]
        );
        assert!(released_chunks(&outputs));
        // the vote stays the one cast
        assert!(sent(&outputs).is_empty());

        // later than delta, the transition is due at once
        let mut chorus = Chorus::new(chorus_context(1, Slot(1), 1));
        chorus.handle_deadline();
        drain(&mut chorus);
        chorus.participate(TimestampDelta::from_millis(250));
        let outputs = drain(&mut chorus);
        assert_eq!(
            timers(&outputs),
            [(TimestampDelta::ZERO, TimerEvent::FallbackTransition)]
        );
    }

    #[test]
    fn opening_after_an_unhandled_deadline_declines_first() {
        let mut chorus = instance_with_proposal(1);

        let late_by = TimestampDelta::from_millis(30);
        chorus.participate(late_by);
        let outputs = drain(&mut chorus);
        // the chunk arrived, but the deadline passed before participation
        assert_eq!(batch_vote_entries(&outputs), [Entry::Negative]);
        assert_eq!(
            timers(&outputs),
            [(
                DELTA.saturating_sub(late_by),
                TimerEvent::FallbackTransition
            )]
        );

        // the deadline timer that follows does nothing
        chorus.handle_deadline();
        assert!(drain(&mut chorus).is_empty());
    }

    // peers' votes can form a positive fast block before this validator's
    // deadline; participating then commit-votes it
    #[test]
    fn a_fast_block_formed_before_the_deadline_is_commit_voted_on_participation() {
        let mut chorus = instance_with_proposal(1);
        for id in [0, 2, 3] {
            chorus.handle_message(NodeId::dummy(id), positive_vote(id));
        }
        let outputs = drain(&mut chorus);
        assert!(sent(&outputs).is_empty());

        chorus.participate(TimestampDelta::ZERO);
        let outputs = drain(&mut chorus);
        let sent = sent(&outputs);
        assert!(
            sent.iter()
                .any(|m| matches!(m, ChorusMessage::FastCommitVote(_)))
        );
        assert!(
            sent.iter()
                .any(|m| matches!(m, ChorusMessage::FastBlock(_)))
        );
        let optimistic =
            |output: &SlotOutput<Chorus>| matches!(output, SlotOutput::CommitOptimistic(_));
        assert!(outputs.iter().any(optimistic));
    }

    // a positive commit certificate adopted before the deadline is held, and
    // finalized on participation
    #[test]
    fn a_commit_qc_held_before_the_deadline_finalizes_on_participation() {
        let mut chorus = instance_with_proposal(1);
        let qc = commit_qc(Entry::Positive(pid()));
        chorus.handle_message(NodeId::dummy(0), ChorusMessage::FastCommitQc(qc));
        assert!(!finalized(&drain(&mut chorus)));

        chorus.participate(TimestampDelta::ZERO);
        assert!(finalized(&drain(&mut chorus)));
    }

    // Quiescence: what the MVBA asks to send while the validator does not
    // participate stays back; its request goes out on the retransmit timer
    // once it participates
    #[test]
    fn a_declined_slot_sends_no_mvba_message() {
        let mut chorus = instance_with_proposal(1);
        chorus.handle_deadline();
        drain(&mut chorus);

        let entries = Lanes::new(1, |_| Entry::Positive(pid()));
        chorus.fallback.want_block(&entries);
        chorus.drain_fallback();
        let outputs = drain(&mut chorus);
        assert!(sent(&outputs).is_empty());
        let retransmit = TimerEvent::Fallback(monad_mvba::TimerEvent::BlockRetransmit(entries));
        assert!(
            timers(&outputs)
                .iter()
                .any(|(_, timer)| *timer == retransmit)
        );

        chorus.participate(TimestampDelta::from_millis(30));
        drain(&mut chorus);
        chorus.handle_timer(retransmit);
        let outputs = drain(&mut chorus);
        let request = |m: &&ChorusMessage| {
            matches!(
                m,
                ChorusMessage::Fallback(monad_mvba::MvbaMessage::BlockRequest(_))
            )
        };
        assert!(sent(&outputs).iter().any(request));
    }

    #[test]
    fn participating_before_the_deadline_votes_with_the_recorded_proposal() {
        let mut chorus = instance_with_proposal(1);
        chorus.participate(TimestampDelta::ZERO);
        assert!(timers(&drain(&mut chorus)).is_empty());

        chorus.handle_deadline();
        let outputs = drain(&mut chorus);
        assert_eq!(batch_vote_entries(&outputs), [Entry::Positive(pid())]);
        assert_eq!(timers(&outputs), [(DELTA, TimerEvent::FallbackTransition)]);
        assert!(released_chunks(&outputs));
    }
}
