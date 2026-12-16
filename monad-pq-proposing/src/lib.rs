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

//! Proposing over the unchanged monad-mcp-proposing runtime (fixed-lead
//! planner with a mempool or random source), as monad-mcp-node wraps it.
//! The mcp `VoteReceived` input is not needed: no mcp planner reads votes.
//!
//! A transaction is not a message of the node. The mempool source takes its
//! transactions from an input of its own, [`TxIngress`], and the node does
//! not know who feeds it. No transaction leaves this node for another one:
//! to choose the proposer of a transaction is the work of the sender.

use std::sync::mpsc::{Receiver, SyncSender, sync_channel};

use bytes::Bytes;
use monad_mcp_common::{FinalizationPath, SlotLifecycle as McpSlotLifecycle};
use monad_mcp_proposing::stub::{
    FixedLeadPlanner, Mempool, MempoolInput, MempoolSource, ProposalSource,
    ProposingInput as RuntimeInput, ProposingRuntime, RandomSource,
};
use monad_pq_api::{
    CommitPath, Component, NodeId, Proposal, ProposalScope, SlotLifecycle, Timestamp, Tx,
    proposing::{ProposingInput, ProposingOutput},
};

// The input of the mempool: the transactions that wait for admission.
pub struct TxIngress(Receiver<Tx>);

impl TxIngress {
    // The ingress and the end that feeds it. A full ingress refuses a
    // transaction, so a flood costs the sender and not the memory of the node.
    pub fn bounded(capacity: usize) -> (SyncSender<Tx>, Self) {
        let (sender, receiver) = sync_channel(capacity);
        (sender, Self(receiver))
    }

    // an ingress that nothing feeds
    pub fn closed() -> Self {
        let (_, ingress) = Self::bounded(1);
        ingress
    }

    // the next transaction that waits, if any
    pub fn try_next(&mut self) -> Option<Tx> {
        self.0.try_recv().ok()
    }
}

// The mempool source with its ingress. It admits what waits there each time
// the runtime calls it. A transaction causes no output, so nothing has to
// wake the node when one arrives.
struct MempoolWithIngress {
    source: MempoolSource,
    ingress: TxIngress,
    // the transactions enter at this node
    me: NodeId,
}

impl MempoolWithIngress {
    fn admit_waiting(&mut self, now: Timestamp) {
        while let Some(tx) = self.ingress.try_next() {
            let from = self.me;
            let input = MempoolInput::Tx { tx, from, at: now };
            self.source.handle_input(input, now);
        }
    }
}

impl ProposalSource for MempoolWithIngress {
    type LocalIn = MempoolInput;

    fn handle_lifecycle(&mut self, event: McpSlotLifecycle) {
        self.source.handle_lifecycle(event);
    }

    fn handle_input(&mut self, input: MempoolInput, now: Timestamp) {
        self.admit_waiting(now);
        self.source.handle_input(input, now);
    }

    fn seal(&mut self, scope: ProposalScope, now: Timestamp) -> Bytes {
        self.admit_waiting(now);
        self.source.seal(scope, now)
    }
}

enum Runtime {
    Mempool(ProposingRuntime<MempoolWithIngress>),
    Random(ProposingRuntime<RandomSource>),
}

pub struct Proposing {
    runtime: Runtime,
}

// deviation(F-path): mcp knows Fast | Fallback; every non-fast PQ path is a
// fallback there. The mcp mempool never reads the path, deviation(F-prop-path).
pub fn finalization_path(path: CommitPath) -> FinalizationPath {
    match path {
        CommitPath::Fast => FinalizationPath::Fast,
        CommitPath::Coda | CommitPath::HaltingGadget | CommitPath::ChainSync => {
            FinalizationPath::Fallback
        }
    }
}

fn lifecycle<S: ProposalSource>(
    runtime: &mut ProposingRuntime<S>,
    event: SlotLifecycle,
    now: Timestamp,
) {
    // deviation(F-lifecycle-map): the planner's chaining gate is CapAgreed
    match event.to_mcp() {
        Some(event) => runtime.handle_input(RuntimeInput::Lifecycle(event), now),
        None => runtime.handle_due(now),
    }
}

impl Proposing {
    // `me` is the node of the planner
    pub fn mempool(
        planner: FixedLeadPlanner,
        mempool: Mempool,
        proposal_size_limit: usize,
        me: NodeId,
        ingress: TxIngress,
    ) -> Self {
        let source = MempoolWithIngress {
            source: MempoolSource::new(mempool, proposal_size_limit),
            ingress,
            me,
        };
        let runtime = Runtime::Mempool(ProposingRuntime::new(planner, source));
        Self { runtime }
    }

    pub fn random(planner: FixedLeadPlanner, source: RandomSource) -> Self {
        let runtime = Runtime::Random(ProposingRuntime::new(planner, source));
        Self { runtime }
    }
}

impl Component for Proposing {
    type Input = ProposingInput;
    type Output = ProposingOutput;
    type PersistK = ();
    type PersistV = ();

    fn handle(&mut self, now: Timestamp, input: ProposingInput) {
        match (&mut self.runtime, input) {
            (Runtime::Mempool(runtime), ProposingInput::Lifecycle(event)) => {
                lifecycle(runtime, event, now)
            }
            (Runtime::Random(runtime), ProposingInput::Lifecycle(event)) => {
                lifecycle(runtime, event, now)
            }
            (Runtime::Mempool(runtime), ProposingInput::Finalized(slot, committed, path)) => {
                tracing::trace!(?slot, path = finalization_path(path).as_str(), "settled");
                let input = RuntimeInput::Source(MempoolInput::Settled { slot, committed });
                runtime.handle_input(input, now);
            }
            // unused inputs, deviation(F-prop-unused): LinkLatency (fixed lead) and
            // ProposingTicket (no execution gate in the mcp planner)
            (Runtime::Mempool(runtime), ProposingInput::LinkLatency(_))
            | (Runtime::Mempool(runtime), ProposingInput::ProposingTicket(_)) => {
                runtime.handle_due(now)
            }
            (Runtime::Random(runtime), ProposingInput::Finalized(..))
            | (Runtime::Random(runtime), ProposingInput::LinkLatency(_))
            | (Runtime::Random(runtime), ProposingInput::ProposingTicket(_)) => {
                runtime.handle_due(now)
            }
        }
    }

    fn poll(&mut self) -> Option<ProposingOutput> {
        let Proposal {
            slot,
            lane,
            payload,
        }: Proposal<Bytes> = match &mut self.runtime {
            Runtime::Mempool(runtime) => runtime.poll(),
            Runtime::Random(runtime) => runtime.poll(),
        }?;
        Some(ProposingOutput::Propose(
            ProposalScope::new(slot, lane),
            payload,
        ))
    }

    fn next_due(&self) -> Option<Timestamp> {
        match &self.runtime {
            Runtime::Mempool(runtime) => runtime.next_due(),
            Runtime::Random(runtime) => runtime.next_due(),
        }
    }

    fn handle_due(&mut self, now: Timestamp) {
        match &mut self.runtime {
            Runtime::Mempool(runtime) => runtime.handle_due(now),
            Runtime::Random(runtime) => runtime.handle_due(now),
        }
    }
}

#[cfg(test)]
mod tests {
    use monad_mcp_proposing::stub::{FixedLeadConfig, MempoolConfig};
    use monad_pq_api::{Lane, Lanes, Slot, TimestampDelta};
    use monad_pq_test_util::single_proposer_epoch;
    use rand::SeedableRng as _;
    use rand_chacha::ChaCha8Rng;

    use super::*;

    const LEAD: TimestampDelta = TimestampDelta::from_millis(60);
    const ME: u64 = 0;

    fn planner() -> FixedLeadPlanner {
        let config = FixedLeadConfig {
            lead: LEAD,
            min_lead: TimestampDelta::ZERO,
            observation_cutoff: 0,
        };
        FixedLeadPlanner::new(NodeId::dummy(ME), single_proposer_epoch(4), config)
    }

    // a mempool proposer and the end that feeds its ingress
    fn mempool_proposing(capacity: usize) -> (SyncSender<Tx>, Proposing) {
        let config = MempoolConfig {
            max_txs: 16,
            max_bytes: 4_096,
            recent_txs: 16,
        };
        let (feed, ingress) = TxIngress::bounded(capacity);
        let me = NodeId::dummy(ME);
        let proposing = Proposing::mempool(planner(), Mempool::new(config), 4_096, me, ingress);
        (feed, proposing)
    }

    fn a_tx(nonce: u64) -> Tx {
        Tx {
            sender: [1; 20],
            nonce,
            payload: Bytes::from_static(b"a transfer"),
            sent_at_ns: 0,
            rpc_received_at_ns: 0,
            mempool_admitted_at_ns: 0,
        }
    }

    fn propose_at_slot_zero(proposing: &mut Proposing) -> (ProposalScope, Bytes) {
        propose_at(proposing, Slot(0), 1_000)
    }

    // opens the slot 900 ms before its deadline and seals at the lead
    fn propose_at(
        proposing: &mut Proposing,
        slot: Slot,
        deadline_ms: u64,
    ) -> (ProposalScope, Bytes) {
        let deadline = Timestamp::from_millis(deadline_ms);
        let opened = SlotLifecycle::Opened { slot, deadline };
        proposing.handle(
            Timestamp::from_millis(deadline_ms - 900),
            ProposingInput::Lifecycle(opened),
        );
        assert!(proposing.poll().is_none());
        let due = proposing.next_due().expect("a seal is due");
        assert_eq!(due, deadline.saturating_sub_delta(LEAD));
        proposing.handle_due(due);
        let Some(ProposingOutput::Propose(scope, bytes)) = proposing.poll() else {
            panic!("a proposal at the seal time");
        };
        (scope, bytes)
    }

    #[test]
    fn the_random_source_proposes_at_the_lead() {
        let source = RandomSource::fixed_size(16, ChaCha8Rng::seed_from_u64(7));
        let mut proposing = Proposing::random(planner(), source);
        let (scope, bytes) = propose_at_slot_zero(&mut proposing);
        assert_eq!(scope, ProposalScope::new(Slot(0), Lane::new_unchecked(0)));
        assert_eq!(bytes.len(), 16);
    }

    #[test]
    fn the_mempool_source_takes_txs_from_its_ingress_and_settles_on_finalized() {
        let empty = {
            let (_feed, mut proposing) = mempool_proposing(4);
            propose_at_slot_zero(&mut proposing).1
        };
        for committed in [true, false] {
            let (feed, mut proposing) = mempool_proposing(4);
            // no input of the node carries the tx: it waits at the ingress
            feed.try_send(a_tx(0)).expect("room");
            let (_, with_tx) = propose_at_slot_zero(&mut proposing);
            // the batch carries the tx
            assert!(with_tx.len() > empty.len());

            let lanes = Lanes::from_vec(vec![committed]).unwrap();
            let finalized = ProposingInput::Finalized(Slot(0), lanes, CommitPath::Coda);
            proposing.handle(Timestamp::from_millis(1_100), finalized);
            let (scope, next) = propose_at(&mut proposing, Slot(1), 2_000);
            assert_eq!(scope.slot, Slot(1));
            // committed: settled for good; excluded: proposed again
            let expected = if committed {
                empty.len()
            } else {
                with_tx.len()
            };
            assert_eq!(next.len(), expected, "committed = {committed}");
        }
    }

    #[test]
    fn a_tx_that_arrives_before_the_seal_is_in_the_proposal() {
        let (feed, mut proposing) = mempool_proposing(4);
        let deadline = Timestamp::from_millis(1_000);
        let opened = SlotLifecycle::Opened {
            slot: Slot(0),
            deadline,
        };
        proposing.handle(
            Timestamp::from_millis(100),
            ProposingInput::Lifecycle(opened),
        );
        // after the last input of the node, before the seal
        feed.try_send(a_tx(0)).expect("room");
        proposing.handle_due(proposing.next_due().expect("a seal is due"));
        let Some(ProposingOutput::Propose(_, bytes)) = proposing.poll() else {
            panic!("a proposal at the seal time");
        };
        assert!(bytes.len() > a_tx(0).payload.len());
    }

    #[test]
    fn a_full_ingress_refuses_and_a_closed_one_proposes_empty_batches() {
        let (feed, mut proposing) = mempool_proposing(2);
        feed.try_send(a_tx(0)).expect("room");
        feed.try_send(a_tx(1)).expect("room");
        assert!(feed.try_send(a_tx(2)).is_err());
        // the seal empties the ingress
        propose_at_slot_zero(&mut proposing);
        feed.try_send(a_tx(2)).expect("room again");

        let config = MempoolConfig {
            max_txs: 16,
            max_bytes: 4_096,
            recent_txs: 16,
        };
        let me = NodeId::dummy(ME);
        let closed = TxIngress::closed();
        let mut unfed = Proposing::mempool(planner(), Mempool::new(config), 4_096, me, closed);
        let (_, mut fed) = mempool_proposing(2);
        let (_, without_feeder) = propose_at_slot_zero(&mut unfed);
        let (_, with_feeder) = propose_at_slot_zero(&mut fed);
        assert_eq!(without_feeder.len(), with_feeder.len());
    }

    // The gate's two late shapes: a slot opened after its seal time but
    // before its deadline is sealed at once; one opened at or after its
    // deadline (opened late after a decline, or materialized) proposes
    // nothing, and a slot completed without an `Opened` neither.
    #[test]
    fn a_slot_opened_late_is_sealed_at_once_and_one_past_its_deadline_never() {
        let source = RandomSource::fixed_size(16, ChaCha8Rng::seed_from_u64(7));
        let mut proposing = Proposing::random(planner(), source);
        let opened = |slot: u64, deadline_ms: u64| {
            ProposingInput::Lifecycle(SlotLifecycle::Opened {
                slot: Slot(slot),
                deadline: Timestamp::from_millis(deadline_ms),
            })
        };
        // seal time 940 ms, opened at 970 ms: sealed at once
        let now = Timestamp::from_millis(970);
        proposing.handle(now, opened(0, 1_000));
        let Some(ProposingOutput::Propose(scope, _)) = proposing.poll() else {
            panic!("a proposal for the slot opened before its deadline");
        };
        assert_eq!(scope.slot, Slot(0));

        // completed without an `Opened`: nothing
        let now = Timestamp::from_millis(1_150);
        let completed = SlotLifecycle::Completed { slot: Slot(1) };
        proposing.handle(now, ProposingInput::Lifecycle(completed));
        assert!(proposing.poll().is_none());
        assert_eq!(proposing.next_due(), None);

        // opened at and after the deadline: dropped, never proposed
        for (slot, deadline_ms, now_ms) in [(2, 1_200, 1_200), (3, 1_300, 1_900)] {
            let now = Timestamp::from_millis(now_ms);
            proposing.handle(now, opened(slot, deadline_ms));
            if let Some(due) = proposing.next_due() {
                proposing.handle_due(due.max(now));
            }
            assert!(proposing.poll().is_none(), "slot {slot}");
            assert_eq!(proposing.next_due(), None, "slot {slot}");
        }
    }

    #[test]
    fn every_non_fast_path_is_an_mcp_fallback() {
        assert_eq!(finalization_path(CommitPath::Fast), FinalizationPath::Fast);
        for path in [
            CommitPath::Coda,
            CommitPath::HaltingGadget,
            CommitPath::ChainSync,
        ] {
            assert_eq!(finalization_path(path), FinalizationPath::Fallback);
        }
    }
}
