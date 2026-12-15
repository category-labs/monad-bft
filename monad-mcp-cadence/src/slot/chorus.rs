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
use bytes::Bytes;
use monad_mcp_common::spec::ValidatorData as _;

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
    types::{
        EpochHandle, FinalizationPath, Lane, Lanes, NodeId, ProposalId, RepeatUntil,
        SignatureCollection, SignedProposalHeader, Slot, SlotOutOfBound, SlotScoped,
        TimestampDelta, ValidatorData, ValidatorIndex, ValidatorSet,
    },
};
pub use super::{
    context::ChorusConfig,
    fast::{BatchVoteMsg, Entry, FallbackVoteMsg},
};
use crate::spec::vote::SignatureCollection as _;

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
    // emitted on D_s + 3*Delta
    DataDeadline,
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

    // Validators to pull the proposal under j from. The signers of the
    // commit certificate share an honest node with its positive voters. In
    // a fallback block, the signers of the entry voted for it or decoded it.
    fn holders(&self, j: Lane, validators: &ValidatorData) -> ValidatorSet {
        let mut holders = self.sigcol().signers(validators).unwrap_or_default();
        if let Self::Fallback { block, .. } = self {
            let entry = block.certified_entries()[j];
            holders.union_with(&entry.signers(validators));
        }
        holders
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
    // a signed header of the lane's proposer, once for each proposal
    HeaderReceived(SignedProposalHeader),

    // DA holds all our own chunks of the proposal
    ObligationFulfilled(ProposalId),

    // the message that encodes to the proposal's root, or the fact that none does
    Resolved(ProposalId, Result<Bytes, InvalidEncoding>),
}

// the chunks decode to no message that encodes to the root of their header
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct InvalidEncoding;

// An effect directed at the DA layer.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ChorusDACommand {
    // A proposal that consensus needs decoded under j, and validators that
    // hold its signed header and can serve its chunks. A later pin of the
    // same proposal adds holders.
    Pin {
        j: Lane,
        pid: ProposalId,
        holders: ValidatorSet,
    },

    // This node halted the slot: DA pulls only this proposal of the lane
    // from now on, or none. Before the halt a node still needs its other
    // pins, for its own fallback entry.
    Halt {
        j: Lane,
        pid: Option<ProposalId>,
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
    // FallbackDecisionDelayElapsed fires without enough evidence, for log throttling
    fallback_waits: u32,
    // FallbackTransitionTimeout fires without 2f+1 admitted votes, for log throttling
    transition_waits: u32,
}

// The data deadline in Deltas after D_s: the first pull at D_s + Delta,
// plus one round trip.
const DATA_DEADLINE_DELTAS: usize = 3;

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
                // a peer certified that 2f+1 validators entered
                // fallback. enter too, building our block from local
                // evidence. if we don't have enough evidence, we will
                // resort to retry mechanism in FallbackDeadline.
                // an unsolicited certificate is checked before it is acted
                // on: entering the fallback path on a forged one would leave
                // this validator alone in an MVBA nobody else runs.

                // TODO: the retry re-derives the cert from our own vote pool
                // and this one is dropped; if the votes never arrive we hold a
                // valid cert yet never enter. Keep it for the deadline path.
                if self.fast.enter_fallback_cert_is_valid(&cert) {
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
            }

            ChorusMessage::Fallback(message) => {
                self.fallback.handle_message(author, message);
                self.drain_fallback();
            }
        }

        self.drain_da_commands();
    }

    fn handle_deadline(&mut self) {
        if self.decided {
            return;
        }

        self.schedule_timer(self.context.delta, TimerEvent::FallbackTransition);
        let data_deadline = self.context.delta * DATA_DEADLINE_DELTAS;
        self.schedule_timer(data_deadline, TimerEvent::DataDeadline);

        if let Some(batch_vote) = self.fast.on_deadline() {
            tracing::debug!(slot = ?self.context.slot, votes = %batch_vote.shape(), "deadline reached, batch vote cast");
            self.broadcast(batch_vote);
        }

        self.drain_da_commands();
    }

    fn handle_timer(&mut self, event: Self::Timer) {
        match event {
            // D_s + Delta, then every Delta if there is not enough votes yet
            // the next check of the transition uses it
            TimerEvent::DataDeadline => self.fast.on_data_deadline(),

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
                                "D+delta: fewer than 2f+1 votes or a candidate without data, waiting"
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
}

impl Chorus {
    // speculatively commit a newly completed fast block, cast our
    // commit vote, and disseminate the block for peers to adopt
    fn commit_fast_block(&mut self, fast_block: FastBlock) {
        tracing::debug!(slot = ?self.context.slot, "fast block formed, commit vote cast");
        let commit_vote = fast_block.commit_vote(&self.context);
        self.push(SlotOutput::CommitOptimistic(fast_block.clone()));
        self.broadcast(commit_vote);
        self.broadcast(fast_block);
    }

    // A decided slot drops its messages, so a late peer finalizes from the
    // repeats of the certificate.
    fn finalize_fast(&mut self, qc: FastCommitQc) {
        let certificate = Outbound::broadcast(qc.clone().into());
        let certificate = certificate.repeat_until(RepeatUntil::CapAdvanced(self.context.slot));
        self.send(certificate);
        self.finalize(SlotFinalization::Fast { qc });
    }

    // A positive lane pins its proposal with the validators that this node
    // counted for it. A node halts when it finalizes, so the halt of each
    // lane comes with it, and then the pin with every validator: a node
    // that decoded the proposal can be one that no certificate names.
    fn pin_final(&mut self, finalization: &SlotFinalization) {
        let validators = self.context.validators();
        let everyone: ValidatorSet = validators.indices().collect();
        for (j, pid) in finalization.pids().into_indexed_iter() {
            self.command_da(ChorusDACommand::Halt { j, pid });
            let Some(pid) = pid else {
                continue;
            };
            let mut holders = self.fast.positive_voters(j, &pid);
            holders.union_with(&finalization.holders(j, self.context.validators()));
            self.command_da(ChorusDACommand::Pin { j, pid, holders });
            let holders = everyone;
            self.command_da(ChorusDACommand::Pin { j, pid, holders });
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

        self.pin_final(&cert);

        self.decided = true;
        self.fallback.abandon();
        self.push(SlotOutput::Finalize(cert));
    }

    /// `propose` is idempotent, so a second certificate changes nothing.
    /// A fast metablock needs no certificate.
    fn enter_fallback(&mut self, cert: Option<EnterFallbackCert>, block: Metablock) {
        self.fallback.propose(block, cert);
        self.drain_fallback();
    }

    /// The MVBA arms its own timers and asks for its own sends; this layer only
    /// converts them, and finalizes once a commit certificate is complete
    fn drain_fallback(&mut self) {
        // drained first: finalize -> abandon clears the MVBA's output queue,
        // which holds the decide-broadcast certificate
        while let Some(output) = self.fallback.poll() {
            match output {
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
            super::test_utils::{chorus_context, dummy_index},
            types::{NodeId, Slot, ValidatorData},
        },
        *,
    };

    #[test]
    fn an_all_negative_vote_pins_nothing() {
        let mut chorus = Chorus::new(chorus_context(0, Slot(1), 2));

        chorus.handle_deadline();

        let mut commands = Vec::new();
        while let Some(output) = chorus.poll() {
            if let SlotOutput::Local(ChorusLocalOut::DA(command)) = output {
                commands.push(command);
            }
        }

        // nothing is available, so the all-negative vote pins no proposal
        assert_eq!(commands, vec![]);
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
        Chorus::new(chorus_context(id, Slot(1), 1))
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
        use monad_mcp_common::spec::ProposalHeader as _;

        use super::super::{
            fast::{Entry, FastCommitVote},
            types::{Lanes, VoteMsg, VotePool},
        };
        use crate::env::stub::{MerkleHash, MerkleRoot, ProposalHeader};

        let mut chorus = Chorus::new(chorus_context(1, Slot(1), 1));

        // a commit qc on an undecoded proposal, signed by validators 0, 2, 3
        let header = ProposalHeader::dummy(Slot(1), MerkleRoot(MerkleHash([1; 32])));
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

        // the DA commands leave before the finalization that closes the slot
        let mut order = Vec::new();
        let mut commands = Vec::new();
        while let Some(output) = chorus.poll() {
            match output {
                SlotOutput::Local(ChorusLocalOut::DA(command)) => {
                    order.push("da");
                    commands.push(command);
                }
                SlotOutput::Finalize(_) => order.push("finalize"),
                _ => {}
            }
        }
        assert_eq!(order, ["da", "da", "da", "finalize"]);

        // No deadline vote arrived, so the first pin names the signers of
        // the certificate: one honest signer voted for the proposal and
        // holds it. The second pin names every validator.
        let j = Lane::new_unchecked(0);
        let pin = |ids: &[u64]| {
            let holders = ids.iter().map(|id| dummy_index(NodeId::dummy(*id)));
            ChorusDACommand::Pin {
                j,
                pid,
                holders: ValidatorSet::from_iter(holders),
            }
        };
        let halt = ChorusDACommand::Halt { j, pid: Some(pid) };
        let expected = [halt, pin(&[0, 2, 3]), pin(&[0, 1, 2, 3])];
        assert_eq!(commands, expected);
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
        let mut chorus = Chorus::new(chorus_context(0, Slot(1), 1));

        chorus.handle_deadline();
        let at_deadline = vec![TimerEvent::FallbackTransition, TimerEvent::DataDeadline];
        assert_eq!(scheduled_timers(&mut chorus), at_deadline);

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
}
