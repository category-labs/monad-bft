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

use std::{collections::HashMap, sync::Arc};

use monad_mcp_cadence::{
    spec::ProposalHeader as _,
    stub::{
        Outbound, SlotConsensus, SlotOutput,
        env::{D33, EncodingScheme, MerkleHash, MerkleRoot, ProposalHeader},
        types::{EpochHandle, ProposerSet, SignedProposalHeader},
    },
};
use monad_mcp_cadence_sim::header_auth;
use monad_mcp_common::{
    Qos, SlotRecipients,
    spec::{KeyPair as _, ProposalKeyPair as _},
    stub::{ProposalKeyPair, PubKey, Stake, ValidatorData},
};
use monad_mcp_epoch::stub::election::{Election, ScheduleError};

use super::{BotCast, DeclineSeed, PqLocalOut, PqTimer, QuantumChorus};
use crate::{
    config::{PqSlotConfig, QuantumConfig, QuantumContext},
    da::{ChorusDAEvent, PqDACommand, ProposalDAEvent},
    finalization::{PqEvent, PqHalt},
    message::{PathVoteBody, PqMessage, PqSlotMessage, VoteBody},
    schedule::message::{RangePathVote, RangeVote, SlotRange},
    sig::{PqVerifier, Signed, StubPq},
    types::{Entry, NodeId, PathEntry, ProposalId, ProposalMap, Slot, TimestampDelta, lane},
};

pub const SLOT: Slot = Slot(7);
pub const DELTA: TimestampDelta = TimestampDelta::from_millis(100);

/// A header signed by validator `signer`, distinct per `byte`, at the lane
/// a fixed schedule gives proposer `signer` (lane 0 past the lanes).
pub fn header(slot: Slot, signer: u64, byte: u8) -> SignedProposalHeader {
    let lane = usize::try_from(signer)
        .ok()
        .and_then(lane)
        .expect("test signers propose on lanes 0..5");
    SignedProposalHeader {
        header: ProposalHeader {
            root: MerkleRoot(MerkleHash([byte; 20])),
            scheme: EncodingScheme::D33(D33 {
                slot,
                lane,
                depth: 3,
                msg_len: 1,
                unix_ts: 0,
            }),
        },
        sig: ProposalKeyPair::dummy(NodeId::dummy(signer)).sign(&[]),
    }
}

pub fn validator_data(n: u64) -> Arc<ValidatorData> {
    Arc::new(validators(n))
}

/// `n` validators of equal stake.
pub fn validators(n: u64) -> ValidatorData {
    let ids: Vec<NodeId> = (0..n).map(NodeId::dummy).collect();
    let valset: HashMap<_, _> = ids.iter().map(|id| (*id, Stake::from(1))).collect();
    let mapping: HashMap<NodeId, PubKey> =
        ids.iter().map(|id| (*id, id.keypair().pubkey())).collect();
    ValidatorData::new(valset, mapping)
}

pub fn context(me: u64, n: u64) -> QuantumContext {
    context_with_verifier(me, n, Arc::new(StubPq::default()))
}

pub fn context_with_verifier(me: u64, n: u64, verifier: Arc<dyn PqVerifier>) -> QuantumContext {
    let scheme = StubPq::default();
    QuantumContext::new(
        NodeId::dummy(me),
        Arc::new(scheme.signer(NodeId::dummy(me))),
        verifier,
        validator_data(n),
        header_auth(),
    )
    .expect("equal stake")
}

/// A shared election, so a test can query the one its slot runs on.
pub struct Shared(pub Arc<dyn Election + Send + Sync>);

impl Election for Shared {
    fn num_lanes(&self) -> usize {
        self.0.num_lanes()
    }

    fn proposers_at(&self, slot: Slot) -> Result<ProposerSet, ScheduleError> {
        self.0.proposers_at(slot)
    }
}

/// The one epoch of `n` validators under `proposers`.
pub fn epoch_handle(n: u64, proposers: Arc<dyn Election + Send + Sync>) -> EpochHandle {
    EpochHandle::new(validators(n), Shared(proposers))
}

pub fn config() -> QuantumConfig {
    QuantumConfig::with_delta(DELTA)
}

pub fn signed_vote(signer: u64, entries: &[Entry]) -> PqMessage {
    let id = NodeId::dummy(signer);
    let body = VoteBody {
        entries: ProposalMap::new(entries.len(), |j| entries[j]),
    };
    PqMessage::Vote(Signed::sign(SLOT, id, body, &StubPq::default().signer(id)))
}

pub fn signed_path_vote(signer: u64, entries: &[PathEntry]) -> PqMessage {
    let id = NodeId::dummy(signer);
    let body = PathVoteBody {
        entries: ProposalMap::new(entries.len(), |j| entries[j]),
    };
    PqMessage::PathVote(Signed::sign(SLOT, id, body, &StubPq::default().signer(id)))
}

/// `signer`'s all-⊥ range vote over `[from, to)`.
pub fn range_vote(signer: u64, from: u64, to: u64) -> RangeVote {
    let id = NodeId::dummy(signer);
    let range = SlotRange::new(Slot(from), Slot(to)).expect("non-empty");
    RangeVote::sign(range, id, &StubPq::default().signer(id))
}

/// `signer`'s all-fast-⊥ range path vote over `[from, to)`.
pub fn range_path_vote(signer: u64, from: u64, to: u64) -> RangePathVote {
    let id = NodeId::dummy(signer);
    let range = SlotRange::new(Slot(from), Slot(to)).expect("non-empty");
    RangePathVote::sign(range, id, &StubPq::default().signer(id))
}

pub fn metablock(entries: &[Entry]) -> ProposalMap<Entry> {
    ProposalMap::new(entries.len(), |j| entries[j])
}

/// The output kinds a test asserts on (`SlotOutput` has no `Debug`).
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Out {
    Timer(TimestampDelta, PqTimer),
    Broadcast(PqMessage),
    Da(PqDACommand),
    Event(PqEvent),
    Halt(PqHalt),
    /// an all-⊥ message left to the runtime's ranges
    Cast(BotCast),
}

/// One slot instance of validator `me`, its own broadcasts looped back as
/// the node does.
pub struct Harness {
    pub slot: QuantumChorus,
    pub me: NodeId,
    pub loopback: bool,
}

impl Harness {
    pub fn new(me: u64, n: u64, proposers: Arc<dyn Election + Send + Sync>) -> Self {
        Self::with_config(me, n, proposers, config())
    }

    pub fn with_config(
        me: u64,
        n: u64,
        proposers: Arc<dyn Election + Send + Sync>,
        config: QuantumConfig,
    ) -> Self {
        Self::with_context(me, n, proposers, context(me, n), config)
    }

    pub fn with_context(
        me: u64,
        n: u64,
        proposers: Arc<dyn Election + Send + Sync>,
        context: QuantumContext,
        config: QuantumConfig,
    ) -> Self {
        let config = PqSlotConfig::new(config, context);
        let epoch_handle = epoch_handle(n, proposers);
        let context = QuantumChorus::context_at(&config, SLOT, &epoch_handle).expect("never fails");
        Self {
            slot: QuantumChorus::new(context),
            me: NodeId::dummy(me),
            loopback: true,
        }
    }

    /// An instance as the fixed-schedule runtime opens it: its all-⊥
    /// messages go to the ranges, which [`Self::drain`] signs over the slot
    /// and hands back as the runtime does.
    pub fn with_ranges(me: u64, n: u64, proposers: Arc<dyn Election + Send + Sync>) -> Self {
        let config = PqSlotConfig::new(config(), context(me, n));
        let epoch_handle = epoch_handle(n, proposers);
        let mut context =
            QuantumChorus::context_at(&config, SLOT, &epoch_handle).expect("never fails");
        context.bot_in_ranges = true;
        Self {
            slot: QuantumChorus::new(context),
            me: NodeId::dummy(me),
            loopback: true,
        }
    }

    /// An instance of a slot `me` did not open by its deadline.
    pub fn not_participating(
        me: u64,
        n: u64,
        proposers: Arc<dyn Election + Send + Sync>,
        seed: DeclineSeed,
    ) -> Self {
        let config = PqSlotConfig::new(config(), context(me, n));
        let epoch_handle = epoch_handle(n, proposers);
        let context = QuantumChorus::context_at(&config, SLOT, &epoch_handle).expect("never fails");
        Self {
            slot: QuantumChorus::not_participating(context, seed),
            me: NodeId::dummy(me),
            loopback: true,
        }
    }

    pub fn drain(&mut self) -> Vec<Out> {
        let mut outs = Vec::new();
        loop {
            outs.extend(self.drain_outputs());
            let casts = self.slot.take_bot_casts();
            if casts.is_empty() {
                return outs;
            }
            let me = u64::from(self.me);
            let s = SLOT.get();
            for cast in casts {
                outs.push(Out::Cast(cast));
                match (cast, self.loopback) {
                    (BotCast::Vote, true) => self.slot.own_range_vote(range_vote(me, s, s + 1)),
                    (BotCast::PathVote, true) => {
                        self.slot.own_range_path_vote(range_path_vote(me, s, s + 1))
                    }
                    _ => {}
                }
            }
        }
    }

    fn drain_outputs(&mut self) -> Vec<Out> {
        let mut outs = Vec::new();
        while let Some(output) = self.slot.poll() {
            let out = match output {
                SlotOutput::ScheduleTimer(delta, timer) => Out::Timer(delta, timer),
                SlotOutput::Send(Outbound { to, message, qos }) => {
                    assert_eq!(
                        to,
                        SlotRecipients::Broadcast,
                        "quantum chorus never unicasts"
                    );
                    assert_eq!(qos, Qos::default(), "the slot retransmits on its own");
                    assert_eq!(message.slot, SLOT);
                    if self.loopback {
                        self.slot.handle_message(self.me, message.clone());
                    }
                    Out::Broadcast(message.message)
                }
                SlotOutput::Local(PqLocalOut::DA(command)) => Out::Da(command),
                SlotOutput::Local(PqLocalOut::Event(event)) => Out::Event(event),
                SlotOutput::CommitOptimistic(never) => match never {},
                SlotOutput::Finalize(halt) => Out::Halt(halt),
                SlotOutput::Fault { reason } => panic!("fault: {reason}"),
            };
            outs.push(out);
        }
        outs
    }

    pub fn deadline(&mut self) -> Vec<Out> {
        self.slot.handle_deadline();
        self.drain()
    }

    pub fn timer(&mut self, timer: PqTimer) -> Vec<Out> {
        self.slot.handle_timer(timer);
        self.drain()
    }

    pub fn message(&mut self, sender: u64, message: PqMessage) -> Vec<Out> {
        let message = PqSlotMessage {
            slot: SLOT,
            message,
        };
        self.slot.handle_message(NodeId::dummy(sender), message);
        self.drain()
    }

    pub fn da(&mut self, j: usize, event: ProposalDAEvent) -> Vec<Out> {
        let j = lane(j).expect("a lane");
        self.slot.handle_input(ChorusDAEvent { j, event });
        self.drain()
    }

    /// Header and the proposer's chunks of `header` for index j.
    pub fn chunk(&mut self, j: usize, header: &SignedProposalHeader) -> Vec<Out> {
        let mut outs = self.da(j, ProposalDAEvent::HeaderSeen(header.clone()));
        outs.extend(self.da(
            j,
            ProposalDAEvent::ProposerObligationFulfilled(header.pid()),
        ));
        outs
    }
}

pub fn pid_of(header: &SignedProposalHeader) -> ProposalId {
    header.pid()
}

pub fn votes(outs: &[Out]) -> Vec<&Signed<VoteBody>> {
    outs.iter()
        .filter_map(|out| match out {
            Out::Broadcast(PqMessage::Vote(vote)) => Some(vote),
            _ => None,
        })
        .collect()
}

pub fn path_votes(outs: &[Out]) -> Vec<&Signed<PathVoteBody>> {
    outs.iter()
        .filter_map(|out| match out {
            Out::Broadcast(PqMessage::PathVote(vote)) => Some(vote),
            _ => None,
        })
        .collect()
}

pub fn events(outs: &[Out]) -> Vec<&PqEvent> {
    outs.iter()
        .filter_map(|out| match out {
            Out::Event(event) => Some(event),
            _ => None,
        })
        .collect()
}

pub fn finals(outs: &[Out]) -> Vec<&PqEvent> {
    events(outs)
        .into_iter()
        .filter(|event| matches!(event, PqEvent::Final { .. }))
        .collect()
}

pub fn halts(outs: &[Out]) -> Vec<&PqHalt> {
    outs.iter()
        .filter_map(|out| match out {
            Out::Halt(halt) => Some(halt),
            _ => None,
        })
        .collect()
}

pub fn da_commands(outs: &[Out]) -> Vec<&PqDACommand> {
    outs.iter()
        .filter_map(|out| match out {
            Out::Da(command) => Some(command),
            _ => None,
        })
        .collect()
}
