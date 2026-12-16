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

use std::{
    cmp::Reverse,
    collections::{BTreeSet, VecDeque},
};

use bytes::Bytes;
use monad_mcp_common::FinalizationPath;
use monad_mcp_proposing::stub::{
    FixedLeadPlanner, Mempool, MempoolInput, MempoolSource, ProposalSource,
    ProposingInput as RuntimeInput, ProposingRuntime, RandomSource,
};
use monad_pq_api::{
    CommitPath, Component, EpochHandle, Lane, NodeId, Outbound, Proposal, ProposalScope, Qos,
    Recipients, Slot, SlotLifecycle, Timestamp, TimestampDelta, Tx,
    proposing::{ProposingInput, ProposingOutput},
};

enum Runtime {
    Mempool(ProposingRuntime<MempoolSource>),
    Random(ProposingRuntime<RandomSource>),
}

pub struct Proposing {
    runtime: Runtime,
    forwarding: Option<Forwarding>,
    link_margin: TimestampDelta,
    outbox: VecDeque<ProposingOutput>,
}

// deviation(F-prop-forward): where a tx goes when this node has no lane soon
#[derive(Clone)]
pub struct ForwardConfig {
    pub me: NodeId,
    pub epoch: EpochHandle,
    // The slot schedule: slot s has the deadline genesis_deadline + s ·
    // slot_interval. Forwarding takes deadlines from it rather than from
    // `Opened`: a slot opens only shortly before its proposals are sealed,
    // too late to aim a tx at it.
    pub genesis_deadline: Timestamp,
    pub slot_interval: TimestampDelta,
    // the planner's lead: a slot is still open for a tx while
    // now < deadline - lead (its proposal is not yet sealed)
    pub lead: TimestampDelta,
    // slots after the first unsealed one that still count as "soon"
    pub margin_slots: u64,
    // slots over which a holder's remaining tenure is counted
    pub horizon: u64,
    // forwarded tx hashes remembered, to admit one that comes back locally
    pub recent: usize,
}

type TxHash = [u8; 32];

struct Forwarding {
    config: ForwardConfig,
    // the agreed cap: every slot below it is finished, never a target
    cap: Slot,
    recent: VecDeque<TxHash>,
    recent_set: BTreeSet<TxHash>,
}

enum Route {
    Admit(Tx),
    Forward(NodeId, Tx),
}

// time for a forwarded tx to reach the holder before its seal; see
// `Proposing::with_link_margin`
pub const DEFAULT_LINK_MARGIN: TimestampDelta = TimestampDelta::from_millis(100);

impl Forwarding {
    fn new(config: ForwardConfig) -> Self {
        Self {
            config,
            cap: Slot::FIRST,
            recent: VecDeque::new(),
            recent_set: BTreeSet::new(),
        }
    }

    // Only the agreed cap matters: deadlines come from the schedule, so an
    // `Opened` (on time, late, or for a slot materialized after its
    // deadline) and a `Completed` without one change nothing here.
    fn observe(&mut self, event: SlotLifecycle) {
        if let SlotLifecycle::CapAgreed { cap } = event {
            self.cap = self.cap.max(cap);
        }
    }

    fn deadline(&self, slot: Slot) -> Option<Timestamp> {
        self.config
            .genesis_deadline
            .checked_add_deltas(self.config.slot_interval, slot.get())
    }

    // the first slot at or above the agreed cap whose proposal is not
    // sealed when a tx sent now arrives (link_margin later), and the margin
    // after it. The chaining gate stays the holder's planner's: a tx aimed
    // at a slot that the gate holds back waits in the holder's mempool for
    // its next sealed lane.
    fn window(&self, now: Timestamp, link_margin: TimestampDelta) -> Option<(Slot, Slot)> {
        let ForwardConfig {
            genesis_deadline,
            slot_interval,
            lead,
            ..
        } = self.config;
        if slot_interval == TimestampDelta::ZERO {
            return None;
        }
        // the seal of slot s is at D_s - lead; the first slot with
        // D_s - lead > arrival, i.e. D_s > arrival + lead
        let after = now
            .checked_add_delta(link_margin)?
            .checked_add_delta(lead)?;
        let by_time = match after.as_nanos().checked_sub(genesis_deadline.as_nanos()) {
            None => 0,
            Some(since) => u64::try_from(since / u128::from(slot_interval.as_nanos()) + 1).ok()?,
        };
        let first = Slot(by_time).max(self.cap);
        // a slot past the representable schedule is never sealed
        self.deadline(first)?;
        let last = first
            .checked_add(self.config.margin_slots)
            .unwrap_or(Slot::MAX);
        Some((first, last))
    }

    fn holds_lane(&self, first: Slot, last: Slot) -> bool {
        let mut slot = first;
        loop {
            let held = self
                .config
                .epoch
                .proposers_at(slot)
                .is_ok_and(|set| set.lane_of(&self.config.me).is_some());
            if held {
                return true;
            }
            match slot.checked_next() {
                Some(next) if next <= last => slot = next,
                _ => return false,
            }
        }
    }

    // after monad-mcp-rpc's choose_leader: among the proposers at `target`,
    // the one in the proposer set (any lane, as `holds_lane` counts) for the
    // most consecutive slots up to the horizon, ties to the lower lane at
    // `target`; never this node
    fn holder(&self, target: Slot) -> Option<NodeId> {
        let epoch = &self.config.epoch;
        let set = epoch.proposers_at(target).ok()?;
        let mut tenures: Vec<(Lane, NodeId, u64)> = set
            .iter()
            .filter_map(|(lane, proposer)| Some((lane, proposer?, 1)))
            .filter(|(_, node, _)| *node != self.config.me)
            .collect();
        for k in 1..self.config.horizon {
            let Some(set) = target
                .checked_add(k)
                .and_then(|slot| epoch.proposers_at(slot).ok())
            else {
                break;
            };
            let mut held = false;
            for (_, node, tenure) in &mut tenures {
                if *tenure == k && set.lane_of(node).is_some() {
                    *tenure += 1;
                    held = true;
                }
            }
            if !held {
                break;
            }
        }
        tenures
            .iter()
            .min_by_key(|(lane, _, tenure)| (Reverse(*tenure), *lane))
            .map(|(_, node, _)| *node)
    }

    // a node with a lane in the window never forwards, so a tx is forwarded
    // only towards a lane holder. One forwarded before comes back (a loop,
    // or a resubmission after a lost forward): admitted here, never dropped
    fn route(&mut self, now: Timestamp, tx: Tx, link_margin: TimestampDelta) -> Route {
        let Some((first, last)) = self.window(now, link_margin) else {
            return Route::Admit(tx);
        };
        if self.holds_lane(first, last) {
            return Route::Admit(tx);
        }
        let Some(holder) = self.holder(first) else {
            return Route::Admit(tx);
        };
        let hash = tx.hash();
        if self.recent_set.contains(&hash) {
            return Route::Admit(tx);
        }
        self.recent.push_back(hash);
        self.recent_set.insert(hash);
        while self.recent.len() > self.config.recent.max(1) {
            let oldest = self.recent.pop_front().expect("over the bound");
            self.recent_set.remove(&oldest);
        }
        Route::Forward(holder, tx)
    }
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
    pub fn mempool(
        planner: FixedLeadPlanner,
        mempool: Mempool,
        proposal_size_limit: usize,
    ) -> Self {
        let source = MempoolSource::new(mempool, proposal_size_limit);
        let runtime = Runtime::Mempool(ProposingRuntime::new(planner, source));
        Self::with_runtime(runtime)
    }

    pub fn random(planner: FixedLeadPlanner, source: RandomSource) -> Self {
        let runtime = Runtime::Random(ProposingRuntime::new(planner, source));
        Self::with_runtime(runtime)
    }

    fn with_runtime(runtime: Runtime) -> Self {
        Self {
            runtime,
            forwarding: None,
            link_margin: DEFAULT_LINK_MARGIN,
            outbox: VecDeque::new(),
        }
    }

    // forward txs this node cannot propose soon to an upcoming lane holder
    pub fn with_forwarding(mut self, config: ForwardConfig) -> Self {
        self.forwarding = Some(Forwarding::new(config));
        self
    }

    // how long a forwarded tx takes to reach the holder: the window starts
    // at the first slot still unsealed that much later (e.g. 2 x delta);
    // DEFAULT_LINK_MARGIN unless set, in any order with with_forwarding
    pub fn with_link_margin(mut self, link_margin: TimestampDelta) -> Self {
        self.link_margin = link_margin;
        self
    }

    // Some(tx) to admit here; None when forwarded (queued)
    fn route(&mut self, now: Timestamp, tx: Tx) -> Option<Tx> {
        let Some(forwarding) = &mut self.forwarding else {
            return Some(tx);
        };
        match forwarding.route(now, tx, self.link_margin) {
            Route::Admit(tx) => Some(tx),
            Route::Forward(holder, tx) => {
                // untouched: the final admitter stamps mempool_admitted_at
                self.outbox.push_back(ProposingOutput::Forward(Outbound {
                    to: Recipients::Node(holder),
                    message: tx,
                    qos: Qos::default(),
                }));
                None
            }
        }
    }
}

impl Component for Proposing {
    type Input = ProposingInput;
    type Output = ProposingOutput;
    type PersistK = ();
    type PersistV = ();

    fn handle(&mut self, now: Timestamp, input: ProposingInput) {
        if let (Some(forwarding), ProposingInput::Lifecycle(event)) = (&mut self.forwarding, &input)
        {
            forwarding.observe(*event);
        }
        let input = match input {
            ProposingInput::Tx { at, from, tx } => match self.route(now, tx) {
                Some(tx) => ProposingInput::Tx { at, from, tx },
                None => return self.handle_due(now),
            },
            other => other,
        };
        match (&mut self.runtime, input) {
            (Runtime::Mempool(runtime), ProposingInput::Lifecycle(event)) => {
                lifecycle(runtime, event, now)
            }
            (Runtime::Random(runtime), ProposingInput::Lifecycle(event)) => {
                lifecycle(runtime, event, now)
            }
            (Runtime::Mempool(runtime), ProposingInput::Tx { at, from, tx }) => {
                let input = RuntimeInput::Source(MempoolInput::Tx { tx, from, at });
                runtime.handle_input(input, now);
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
            (Runtime::Random(runtime), ProposingInput::Tx { from, .. }) => {
                tracing::debug!(?from, "no mempool, tx dropped");
                runtime.handle_due(now);
            }
            (Runtime::Random(runtime), ProposingInput::Finalized(..))
            | (Runtime::Random(runtime), ProposingInput::LinkLatency(_))
            | (Runtime::Random(runtime), ProposingInput::ProposingTicket(_)) => {
                runtime.handle_due(now)
            }
        }
    }

    fn poll(&mut self) -> Option<ProposingOutput> {
        if let Some(output) = self.outbox.pop_front() {
            return Some(output);
        }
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
    use monad_mcp_common::stub::ValidatorData;
    use monad_mcp_epoch::stub::election::{
        ProposerScheduleConfig, RotatingProposerSchedule, RoundRobinLeaderSchedule,
    };
    use monad_mcp_proposing::stub::{FixedLeadConfig, MempoolConfig};
    use monad_pq_api::Lanes;
    use monad_pq_test_util::{epoch_with, single_proposer_epoch};
    use rand::SeedableRng as _;
    use rand_chacha::ChaCha8Rng;

    use super::*;

    const LEAD: TimestampDelta = TimestampDelta::from_millis(60);
    // slot s has the deadline 1 s + s · 100 ms
    const GENESIS_DEADLINE: Timestamp = Timestamp::from_millis(1_000);
    const SLOT_INTERVAL: TimestampDelta = TimestampDelta::from_millis(100);

    fn planner() -> FixedLeadPlanner {
        let config = FixedLeadConfig {
            lead: LEAD,
            min_lead: TimestampDelta::ZERO,
            observation_cutoff: 0,
        };
        FixedLeadPlanner::new(NodeId::dummy(0), single_proposer_epoch(4), config)
    }

    // n = 8 validators, 5 lanes held by nodes 0..5 for good
    fn forwarding_node(me: u64) -> Proposing {
        let epoch = epoch_with(8, 5);
        let planner_config = FixedLeadConfig {
            lead: LEAD,
            min_lead: TimestampDelta::ZERO,
            observation_cutoff: 0,
        };
        let planner = FixedLeadPlanner::new(NodeId::dummy(me), epoch.clone(), planner_config);
        let mempool = Mempool::new(MempoolConfig {
            max_txs: 16,
            max_bytes: 4_096,
            recent_txs: 16,
        });
        let forward = ForwardConfig {
            me: NodeId::dummy(me),
            epoch,
            genesis_deadline: GENESIS_DEADLINE,
            slot_interval: SLOT_INTERVAL,
            lead: LEAD,
            margin_slots: 2,
            horizon: 16,
            recent: 64,
        };
        Proposing::mempool(planner, mempool, 4_096).with_forwarding(forward)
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

    fn open_slot_zero(proposing: &mut Proposing) {
        let opened = SlotLifecycle::Opened {
            slot: Slot(0),
            deadline: Timestamp::from_millis(1_000),
        };
        proposing.handle(
            Timestamp::from_millis(100),
            ProposingInput::Lifecycle(opened),
        );
    }

    fn send_tx(proposing: &mut Proposing, tx: Tx) -> Vec<ProposingOutput> {
        let input = ProposingInput::Tx {
            at: Timestamp::from_millis(150),
            from: NodeId::dummy(7),
            tx,
        };
        proposing.handle(Timestamp::from_millis(150), input);
        std::iter::from_fn(|| proposing.poll()).collect()
    }

    fn forwarded(outputs: &[ProposingOutput]) -> Vec<(Recipients, Tx)> {
        outputs
            .iter()
            .filter_map(|output| match output {
                ProposingOutput::Forward(Outbound { to, message, .. }) => {
                    Some((to.clone(), message.clone()))
                }
                ProposingOutput::Propose(..) => None,
            })
            .collect()
    }

    #[test]
    fn a_laneless_node_forwards_to_the_most_tenured_holder() {
        // n = 8, 5 lanes: nodes 5, 6, 7 hold none; every holder keeps its
        // lane past the horizon, so the tie goes to lane 0 (node 0)
        for me in [5, 6, 7] {
            let mut proposing = forwarding_node(me);
            open_slot_zero(&mut proposing);
            let outputs = send_tx(&mut proposing, a_tx(0));
            // unchanged: the final admitter stamps mempool_admitted_at
            assert_eq!(
                forwarded(&outputs),
                vec![(Recipients::Node(NodeId::dummy(0)), a_tx(0))],
                "me = {me}"
            );
        }
    }

    #[test]
    fn a_lane_holder_admits_and_proposes_the_tx() {
        for me in 0..5 {
            let mut proposing = forwarding_node(me);
            open_slot_zero(&mut proposing);
            assert!(forwarded(&send_tx(&mut proposing, a_tx(0))).is_empty());
            let due = proposing.next_due().expect("a seal is due");
            proposing.handle_due(due);
            let Some(ProposingOutput::Propose(scope, bytes)) = proposing.poll() else {
                panic!("a proposal");
            };
            assert_eq!(scope.slot, Slot(0));
            // an empty sealed batch is a few bytes; this one carries the tx
            assert!(bytes.len() > a_tx(0).payload.len(), "me = {me}");
        }
    }

    #[test]
    fn a_resubmitted_forwarded_tx_is_admitted_not_forwarded_again() {
        let mut proposing = forwarding_node(6);
        open_slot_zero(&mut proposing);
        // the forward is lost on the way; the client resubmits
        assert_eq!(forwarded(&send_tx(&mut proposing, a_tx(0))).len(), 1);
        assert!(forwarded(&send_tx(&mut proposing, a_tx(0))).is_empty());
        // another tx still goes
        assert_eq!(forwarded(&send_tx(&mut proposing, a_tx(1))).len(), 1);

        // the routing decision itself: forward once, then admit here
        let forwarding = proposing.forwarding.as_mut().expect("configured");
        let now = Timestamp::from_millis(150);
        let decisions: Vec<bool> = (0..2)
            .map(|_| {
                matches!(
                    forwarding.route(now, a_tx(2), DEFAULT_LINK_MARGIN),
                    Route::Forward(..)
                )
            })
            .collect();
        assert_eq!(decisions, vec![true, false]);
        assert!(matches!(
            forwarding.route(now, a_tx(2), DEFAULT_LINK_MARGIN),
            Route::Admit(tx) if tx == a_tx(2)
        ));
    }

    // the schedule the node runs: lanes rotate, so the holder is picked by
    // its remaining time in the proposer set at the first slot a tx can
    // still reach (now + link margin before the seal)
    #[test]
    fn on_a_rotating_schedule_the_holder_holds_a_lane_at_arrival() {
        let cfg = ProposerScheduleConfig {
            concurrent_proposers: 5,
            observation_cutoff: 5,
            rotation_slack: 3,
            slots_per_epoch: 400,
        };
        let algorithm = RoundRobinLeaderSchedule::new(&cfg);
        let schedule = RotatingProposerSchedule::new(cfg, algorithm, &ValidatorData::dummy(8))
            .expect("a valid schedule");
        let epoch = EpochHandle::new(ValidatorData::dummy(8), schedule);
        // 100 ms slots, deadlines 1 s ahead; no slot is ever opened
        let deadline = |slot: u64| Timestamp::from_millis(1_000 + 100 * slot);
        let mut forwards = 0;
        for me in 0..8 {
            let config = ForwardConfig {
                me: NodeId::dummy(me),
                epoch: epoch.clone(),
                genesis_deadline: GENESIS_DEADLINE,
                slot_interval: SLOT_INTERVAL,
                lead: LEAD,
                margin_slots: 2,
                horizon: 16,
                recent: 64,
            };
            let mut forwarding = Forwarding::new(config);
            for step in 0..100 {
                let now = Timestamp::from_millis(1_000 + 100 * step + 30);
                let arrival = now + DEFAULT_LINK_MARGIN;
                let tx = a_tx(me * 1_000 + step);
                let Route::Forward(holder, _) = forwarding.route(now, tx, DEFAULT_LINK_MARGIN)
                else {
                    continue;
                };
                forwards += 1;
                assert_ne!(holder, NodeId::dummy(me));
                // the first slot still unsealed when the tx arrives
                let first = (0..)
                    .map(Slot)
                    .find(|slot| deadline(slot.get()).saturating_sub_delta(LEAD) > arrival)
                    .expect("a later slot");
                let set = epoch.proposers_at(first).unwrap();
                assert!(set.lane_of(&holder).is_some(), "me {me} step {step}");
                // and this node holds no lane in the window it forwarded from
                for slot in first.get()..=first.get() + 2 {
                    let set = epoch.proposers_at(Slot(slot)).unwrap();
                    assert!(set.lane_of(&NodeId::dummy(me)).is_none());
                }
            }
        }
        // 8 validators, 5 lanes: some node is laneless at some point
        assert!(forwards > 0);
    }

    // With the gate a slot opens only a lead before its deadline, after the
    // last moment a forwarded tx could reach its holder in time: the target
    // comes from the schedule, and no `Opened` is needed.
    #[test]
    fn a_laneless_node_forwards_before_any_slot_opens() {
        let mut proposing = forwarding_node(6);
        assert_eq!(
            forwarded(&send_tx(&mut proposing, a_tx(0))),
            vec![(Recipients::Node(NodeId::dummy(0)), a_tx(0))]
        );
    }

    // The target is the first slot whose seal (D_s - lead) is after the
    // tx's arrival, never one below the agreed cap; `Opened` after the
    // deadline (a late or materialized slot) and `Completed` without an
    // `Opened` (a slot that halted declined) change nothing.
    #[test]
    fn the_target_follows_the_schedule_and_the_agreed_cap() {
        let mut proposing = forwarding_node(6);
        let window = |proposing: &Proposing, now_ms: u64| {
            let forwarding = proposing.forwarding.as_ref().expect("configured");
            forwarding.window(Timestamp::from_millis(now_ms), DEFAULT_LINK_MARGIN)
        };
        // before genesis: slot 0, sealed at 940 ms
        assert_eq!(window(&proposing, 0), Some((Slot(0), Slot(2))));
        assert_eq!(window(&proposing, 739), Some((Slot(0), Slot(2))));
        // a tx sent at 840 ms arrives at 940 ms, the seal of slot 0
        assert_eq!(window(&proposing, 840), Some((Slot(1), Slot(3))));
        // at 5 s: D_s > 5.16 s, s = 42
        assert_eq!(window(&proposing, 5_000), Some((Slot(42), Slot(44))));
        let at = Timestamp::from_millis(5_000);
        for event in [
            SlotLifecycle::Completed { slot: Slot(43) },
            SlotLifecycle::Opened {
                slot: Slot(30),
                deadline: Timestamp::from_millis(4_000),
            },
            SlotLifecycle::ExecAgreed { cap: Slot(20) },
        ] {
            proposing.handle(at, ProposingInput::Lifecycle(event));
            assert_eq!(window(&proposing, 5_000), Some((Slot(42), Slot(44))));
        }
        // a cap ahead of the local clock (this node's clock is behind)
        proposing.handle(
            at,
            ProposingInput::Lifecycle(SlotLifecycle::CapAgreed { cap: Slot(50) }),
        );
        assert_eq!(window(&proposing, 5_000), Some((Slot(50), Slot(52))));
        // a lower cap never moves it back
        proposing.handle(
            at,
            ProposingInput::Lifecycle(SlotLifecycle::CapAgreed { cap: Slot(45) }),
        );
        assert_eq!(window(&proposing, 5_000), Some((Slot(50), Slot(52))));
        assert_eq!(window(&proposing, 6_000), Some((Slot(52), Slot(54))));
        // the forward itself: to the holder of the target
        assert_eq!(forwarded(&send_tx(&mut proposing, a_tx(0))).len(), 1);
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
    fn the_mempool_source_takes_txs_and_settles_on_finalized() {
        let config = MempoolConfig {
            max_txs: 16,
            max_bytes: 4_096,
            recent_txs: 16,
        };
        let empty = {
            let mut proposing = Proposing::mempool(planner(), Mempool::new(config), 4_096);
            propose_at_slot_zero(&mut proposing).1
        };
        for committed in [true, false] {
            let mut proposing = Proposing::mempool(planner(), Mempool::new(config), 4_096);
            let tx = Tx {
                sender: [1; 20],
                nonce: 0,
                payload: Bytes::from_static(b"a transfer"),
                sent_at_ns: 0,
                rpc_received_at_ns: 0,
                mempool_admitted_at_ns: 0,
            };
            let input = ProposingInput::Tx {
                at: Timestamp::from_millis(50),
                from: NodeId::dummy(2),
                tx,
            };
            proposing.handle(Timestamp::from_millis(50), input);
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
