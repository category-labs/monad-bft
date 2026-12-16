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

use bytes::Bytes;
use monad_mcp_common::{
    FinalizationPath, Lanes, Proposal, ProposalScope, Slot, SlotLifecycle, Timestamp,
};
use monad_mcp_ledger::Tx;
use rand_chacha::ChaCha8Rng;

use super::Component;
use crate::{
    cadence::env::Scheme,
    common::{NodeCredential, NodeId},
    config::{ProposalConfig, SourceKind},
    da::FirstHopDissemination,
    epoch::EpochHandle,
    proposing::{
        self, FixedLeadPlanner, Mempool, MempoolInput, MempoolSource, ProposalSource,
        ProposingRuntime, RandomSource, VoteReceived,
    },
};

pub enum ProposingInput {
    Lifecycle(SlotLifecycle),
    // demo(tx-timeline): `at` stamps mempool admission
    Tx { at: Timestamp, from: NodeId, tx: Tx },
    // the lanes the slot's finalization commits, and the path it took
    Finalized(Slot, Lanes<bool>, FinalizationPath),
    // every lane and every voter, this node included
    VoteReceived(VoteReceived),
}

// A proposal of this node at its time, encoded and signed, with the
// first-hop send order the planner chose; None: the order of the chunk
// assignment
pub struct ProposingOutput {
    pub first_hop: FirstHopDissemination,
    pub send_order: Option<Vec<NodeId>>,
}

// What makes a sealed proposal a first hop: the encoding scheme, the
// proposal key of this node, and the validators of each slot.
pub struct FirstHopEncoder {
    scheme: Scheme,
    credential: NodeCredential,
    epoch_handle: EpochHandle,
}

impl FirstHopEncoder {
    pub fn new(scheme: Scheme, credential: NodeCredential, epoch_handle: EpochHandle) -> Self {
        Self {
            scheme,
            credential,
            epoch_handle,
        }
    }

    // None, logged: the slot has no validators here, or no tree fits the payload
    fn encode(&self, proposal: &Proposal<Bytes>) -> Option<FirstHopDissemination> {
        let scope = ProposalScope::new(proposal.slot, proposal.lane);
        let Ok(validators) = self.epoch_handle.validators_at(proposal.slot) else {
            tracing::warn!(?scope, "no validators for the slot of our proposal");
            return None;
        };
        let first_hop = FirstHopDissemination::build(
            self.scheme,
            scope,
            &proposal.payload,
            &self.credential,
            &validators,
        );
        if first_hop.is_none() {
            tracing::warn!(?scope, "proposal does not fit the scheme");
        }
        first_hop
    }

    // the next sealed proposal that encodes, as an output, with the
    // first-hop send order of its planner
    fn next_output(
        &self,
        mut next_sealed: impl FnMut() -> Option<(Proposal<Bytes>, Option<Vec<NodeId>>)>,
    ) -> Option<ProposingOutput> {
        loop {
            let (proposal, send_order) = next_sealed()?;
            if let Some(first_hop) = self.encode(&proposal) {
                return Some(ProposingOutput {
                    first_hop,
                    send_order,
                });
            }
        }
    }
}

// any proposing component; the node holds one and never knows which
pub type Proposing = Box<dyn Component<Input = ProposingInput, Output = ProposingOutput> + Send>;

impl Component for Proposing {
    type Input = ProposingInput;
    type Output = ProposingOutput;

    fn handle(&mut self, now: Timestamp, input: ProposingInput) {
        (**self).handle(now, input);
    }

    fn poll(&mut self) -> Option<ProposingOutput> {
        (**self).poll()
    }

    fn next_due(&self) -> Option<Timestamp> {
        (**self).next_due()
    }

    fn handle_due(&mut self, now: Timestamp) {
        (**self).handle_due(now);
    }
}

// the next sealed proposal of a runtime, with the first-hop send order of
// its planner: that of the adaptive lead once it is warm, else None
fn sealed<S: ProposalSource>(
    runtime: &mut ProposingRuntime<S>,
) -> Option<(Proposal<Bytes>, Option<Vec<NodeId>>)> {
    let proposal = runtime.poll()?;
    let send_order = runtime.send_order(proposal.slot).map(<[NodeId]>::to_vec);
    Some((proposal, send_order))
}

// decides when we propose in a slot and proposes the mempool's head
pub struct MempoolProposing {
    runtime: ProposingRuntime<MempoolSource>,
    encoder: FirstHopEncoder,
}

impl MempoolProposing {
    pub fn new(
        planner: FixedLeadPlanner,
        config: &ProposalConfig,
        mempool: Mempool,
        encoder: FirstHopEncoder,
    ) -> Self {
        let source = MempoolSource::new(mempool, config.proposal_size_limit());
        let runtime = ProposingRuntime::new(planner, source);
        Self { runtime, encoder }
    }
}

impl Component for MempoolProposing {
    type Input = ProposingInput;
    type Output = ProposingOutput;

    fn handle(&mut self, now: Timestamp, input: ProposingInput) {
        use proposing::ProposingInput as RuntimeInput;

        let input = match input {
            ProposingInput::Lifecycle(event) => RuntimeInput::Lifecycle(event),
            ProposingInput::Tx { at, from, tx } => {
                RuntimeInput::Source(MempoolInput::Tx { tx, from, at })
            }
            ProposingInput::Finalized(slot, committed, path) => {
                // the planner's own-slot report, then the mempool
                let finalized = RuntimeInput::Finalized(slot, committed.clone(), path);
                self.runtime.handle_input(finalized, now);
                RuntimeInput::Source(MempoolInput::Settled { slot, committed })
            }
            // the adaptive lead learns from the votes of every peer
            ProposingInput::VoteReceived(vote) => RuntimeInput::Vote(vote),
        };
        self.runtime.handle_input(input, now);
    }

    fn next_due(&self) -> Option<Timestamp> {
        self.runtime.next_due()
    }

    fn handle_due(&mut self, now: Timestamp) {
        self.runtime.handle_due(now);
    }

    fn poll(&mut self) -> Option<ProposingOutput> {
        self.encoder.next_output(|| sealed(&mut self.runtime))
    }
}

// proposes random bytes when the schedule says so, for load tests without
// clients and for scenarios that do not care what a proposal carries; with
// the fixed source, every proposal is exactly the size limit
pub struct RandomProposing {
    runtime: ProposingRuntime<RandomSource>,
    encoder: FirstHopEncoder,
}

impl RandomProposing {
    pub fn new(
        planner: FixedLeadPlanner,
        config: &ProposalConfig,
        rng: ChaCha8Rng,
        encoder: FirstHopEncoder,
    ) -> Self {
        let limit = config.proposal_size_limit();
        let source = match config.source {
            SourceKind::Fixed => RandomSource::fixed_size(limit, rng),
            SourceKind::Random | SourceKind::Mempool => RandomSource::log_uniform(limit, rng),
        };
        let runtime = ProposingRuntime::new(planner, source);
        Self { runtime, encoder }
    }
}

impl Component for RandomProposing {
    type Input = ProposingInput;
    type Output = ProposingOutput;

    fn handle(&mut self, now: Timestamp, input: ProposingInput) {
        use proposing::ProposingInput as RuntimeInput;

        match input {
            ProposingInput::Lifecycle(event) => {
                self.runtime
                    .handle_input(RuntimeInput::Lifecycle(event), now);
            }
            ProposingInput::Tx { from, .. } => {
                tracing::debug!(?from, "no mempool, tx dropped");
                self.runtime.handle_due(now);
            }
            // the adaptive lead learns from the votes of every peer
            ProposingInput::VoteReceived(vote) => {
                self.runtime.handle_input(RuntimeInput::Vote(vote), now);
            }
            ProposingInput::Finalized(slot, committed, path) => {
                let finalized = RuntimeInput::Finalized(slot, committed, path);
                self.runtime.handle_input(finalized, now);
            }
        }
    }

    fn next_due(&self) -> Option<Timestamp> {
        self.runtime.next_due()
    }

    fn handle_due(&mut self, now: Timestamp) {
        self.runtime.handle_due(now);
    }

    fn poll(&mut self) -> Option<ProposingOutput> {
        self.encoder.next_output(|| sealed(&mut self.runtime))
    }
}

#[cfg(test)]
mod tests {
    use monad_mcp_common::Lane;
    use monad_mcp_ledger::decode_sealed_batch; // demo(tx-timeline)

    use super::*;
    use crate::config::NodeConfig;

    fn config() -> NodeConfig {
        NodeConfig::single_node(0, Timestamp::from_millis(10_000), "unused-ledger")
    }

    fn encoder_of(config: &NodeConfig) -> FirstHopEncoder {
        let epoch_handle = config.epoch_manager().unwrap().genesis();
        let scheme = config.proposal.encoding_scheme;
        FirstHopEncoder::new(scheme, config.credential(), epoch_handle)
    }

    fn proposing_of(config: &NodeConfig) -> MempoolProposing {
        let epoch_handle = config.epoch_manager().unwrap().genesis();
        let planner = config.planner(epoch_handle);
        let mempool = Mempool::new(config.mempool.into());
        MempoolProposing::new(planner, &config.proposal, mempool, encoder_of(config))
    }

    #[test]
    fn the_largest_proposal_size_limit_still_encodes() {
        let encoder = encoder_of(&config());
        let encodes = |len| {
            let proposal = Proposal {
                slot: Slot(0),
                lane: Lane::new_unchecked(0),
                payload: Bytes::from(vec![7; len]),
            };
            encoder.encode(&proposal).is_some()
        };
        let max = ProposalConfig::MAX_PROPOSAL_SIZE_LIMIT;
        assert!(!encodes(max + 1));
        assert!(encodes(max));
    }

    // demo(tx-timeline)
    #[test]
    fn a_proposal_is_sealed_at_the_time_it_is_released() {
        let mut proposing = proposing_of(&config());
        let deadline = Timestamp::from_millis(10_000);
        let slot = Slot(0);
        let opened = SlotLifecycle::Opened { slot, deadline };
        proposing.handle(
            Timestamp::from_millis(1_000),
            ProposingInput::Lifecycle(opened),
        );
        let due = proposing.next_due().expect("a seal is due");
        proposing.handle_due(due);

        let proposal = proposing.runtime.poll();
        let proposal = proposal.expect("a proposal at the seal time");
        assert_eq!(proposal.slot, Slot(0));
        let sealed_at_ns = due.as_nanos() as u64;
        assert_eq!(
            decode_sealed_batch(&proposal.payload).unwrap(),
            (sealed_at_ns, vec![])
        );
    }

    #[test]
    fn a_sealed_proposal_leaves_as_its_first_hop() {
        let mut proposing = proposing_of(&config());
        let deadline = Timestamp::from_millis(10_000);
        let opened = SlotLifecycle::Opened {
            slot: Slot(0),
            deadline,
        };
        proposing.handle(
            Timestamp::from_millis(1_000),
            ProposingInput::Lifecycle(opened),
        );
        let due = proposing.next_due().expect("a seal is due");
        proposing.handle_due(due);

        let output = proposing.poll().expect("a first hop at the seal time");
        let header = output.first_hop.header();
        assert_eq!(header.scope.slot, Slot(0));
        assert_eq!(header.scheme, config().proposal.encoding_scheme);
        // a lone validator is the proposer, and it sends to no other node
        assert!(output.first_hop.signed_header_recipients().is_empty());
    }
}
