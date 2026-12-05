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

//! Exercises the gate conductor: slots on the fixed schedule
//! `D_s = D_0 + s·τ`, opened at `D_s − OPEN_LEAD` and at most `B` past the
//! completed prefix, declined at their deadline if not open. Steady state
//! with the production Chorus and with a dummy slot consensus, a node cut
//! off that catches up by the cap jump, and a global stall that every node
//! declines through.

mod helper;

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    sync::{Arc, Mutex},
    time::Duration,
};

use cadence::{
    conductor::{GateConductor, GateConfig},
    slot::{
        chorus::{Chorus, ChorusConfig, Entry, SlotFinalization},
        dummy::{DummySlotConsensus, DummySlotConsensusConfig},
    },
};
use helper::{expect_finalized, expect_finalized_at};
use monad_mcp_cadence::stub as cadence;
use monad_mcp_cadence_sim::{
    CadenceSwarm, CadenceSwarmBuilder, LogEvent, MockDa, header_auth,
    partial_sync::{Effect, Episode, Latency, PartialSync, Scope},
};
use monad_mcp_common::{
    Slot, Timestamp, TimestampDelta,
    stub::{NodeCredential, NodeId, ValidatorData},
};
use monad_mcp_epoch::stub::{
    EpochHandle,
    election::{
        CreditLotterySchedule, ProposerScheduleConfig, RotatingProposerSchedule,
        RoundRobinLeaderSchedule,
    },
};
use monad_mcp_proposing::stub::{FixedLeadConfig, FixedLeadPlanner};
use monad_sim::Time;
use monad_sim_swarm::Network;

const NODES: u64 = 4;
const SLOT_INTERVAL: u64 = 100; // tau
const LATENCY: u64 = 50; // networking latency
const DELTA: u64 = 100; // Chorus latency bound (Delta); Chorus variant only
const GENESIS_DEADLINE: Timestamp = Timestamp::from_millis(100);
// start(s) = D_s − OPEN_LEAD = s · tau
const OPEN_LEAD: u64 = 100;
// B. The fast path finalizes two latencies after the deadline, so
// OPEN_LEAD + 2 · LATENCY ≤ B · tau holds with room
const CONCURRENCY: NonZeroU64 = NonZeroU64::new(4).unwrap();
const LAG_THRESHOLD: NonZeroU64 = NonZeroU64::new(4).unwrap();
// the proposer seals this long before the deadline; below OPEN_LEAD
const SEAL_LEAD: u64 = 60;

fn conductor(epoch_handle: &EpochHandle) -> GateConductor {
    let config = GateConfig::new(
        GENESIS_DEADLINE,
        TimestampDelta::from_millis(SLOT_INTERVAL),
        TimestampDelta::from_millis(OPEN_LEAD),
        CONCURRENCY,
        LAG_THRESHOLD,
    )
    .unwrap();
    GateConductor::genesis(config, epoch_handle.clone())
}

// D_s = GENESIS_DEADLINE + s · tau
fn deadline(slot: u64) -> Timestamp {
    GENESIS_DEADLINE
        .checked_add_deltas(TimestampDelta::from_millis(SLOT_INTERVAL), slot)
        .unwrap()
}

fn start(slot: u64) -> Timestamp {
    deadline(slot).saturating_sub_delta(TimestampDelta::from_millis(OPEN_LEAD))
}

fn millis(millis: u64) -> TimestampDelta {
    TimestampDelta::from_millis(millis)
}

fn time(millis: u64) -> Time {
    Time(0) + Duration::from_millis(millis)
}

// NODES dummy validators, with one lane under the credit lottery
fn epoch_handle() -> EpochHandle {
    let validators = ValidatorData::dummy(NODES);
    let config = ProposerScheduleConfig {
        concurrent_proposers: 1,
        observation_cutoff: 0,
        rotation_slack: 1,
        slots_per_epoch: 1_000, // never crossed in this test
    };
    let algorithm = CreditLotterySchedule::recommended(&config, 0xC0FFEE);
    let election = RotatingProposerSchedule::new(config, algorithm, &validators).unwrap();
    EpochHandle::new(validators, election)
}

fn chorus_config(id: u64) -> ChorusConfig {
    ChorusConfig {
        delta: millis(DELTA),
        credential: NodeCredential::dummy(id),
        header_auth: Arc::new(|_, _, _| false),
    }
}

fn chorus_swarm(network: Network<NodeId, ChorusSimMessage>) -> CadenceSwarm<Chorus, GateConductor> {
    let mut builder = CadenceSwarmBuilder::<Chorus, _>::new();
    builder.set_network(network);

    let epoch_handle = epoch_handle();
    for i in 0..NODES {
        let id = NodeId::dummy(i);
        let conductor = conductor(&epoch_handle);
        builder.add_node(id, conductor, chorus_config(i), epoch_handle.clone());
    }
    builder.build()
}

type ChorusSimMessage =
    monad_mcp_cadence_sim::SimMessage<cadence::CadenceWireMsg<Chorus, GateConductor>>;

fn reliable<M>() -> Network<NodeId, M> {
    Network::reliable(millis(LATENCY).as_duration())
}

// Every node opens every slot at its start, never declines, and finalizes it
// `after` its deadline.
fn expect_steady_state<S>(
    swarm: &CadenceSwarm<S, GateConductor>,
    slots: std::ops::RangeInclusive<u64>,
    after: TimestampDelta,
) where
    S: cadence::SlotConsensus + 'static,
    cadence::CadenceRuntime<S, GateConductor>: Send,
    cadence::CadenceWireMsg<S, GateConductor>: Send,
{
    for node_id in (0..NODES).map(NodeId::dummy) {
        expect_finalized(swarm, node_id, slots.clone());
        expect_finalized_at(
            swarm,
            node_id,
            slots.clone().map(|slot| deadline(slot) + after),
        );

        let opened = swarm.log().get_opened(node_id);
        let opened = opened
            .into_iter()
            .filter(|(_, slot)| slots.contains(&slot.get()));
        let expected = slots.clone().map(|slot| (start(slot), Slot(slot)));
        assert_eq!(opened.collect::<Vec<_>>(), expected.collect::<Vec<_>>());
    }
}

#[test]
fn steady_state_finalizes_every_slot_on_schedule_with_dummy_slot_consensus() {
    // Dummy: each node votes on its slot deadline and finalizes once the
    // quorum of votes arrives, one latency after the deadline.
    let mut builder = CadenceSwarmBuilder::<DummySlotConsensus, _>::new();
    builder.set_network(reliable());

    let epoch_handle = epoch_handle();
    for i in 0..NODES {
        let id = NodeId::dummy(i);
        let slot_config = DummySlotConsensusConfig {
            quorum: NODES as usize,
            key: Arc::new(id.keypair()),
        };
        builder.add_node(
            id,
            conductor(&epoch_handle),
            slot_config,
            epoch_handle.clone(),
        );
    }

    let mut swarm = builder.build();
    swarm.run_until(deadline(9) + millis(LATENCY));

    expect_steady_state(&swarm, 0..=9, millis(LATENCY));
}

#[test]
fn steady_state_finalizes_every_slot_on_schedule_with_chorus() {
    // The fast path finalizes two latencies after the slot deadline: batch
    // votes at +1 latency form the fast block, commit votes at +2 latencies
    // the fast commit certificate.
    let mut swarm = chorus_swarm(reliable());
    swarm.run_until(deadline(9) + millis(2 * LATENCY));

    expect_steady_state(&swarm, 0..=9, millis(2 * LATENCY));
}

/// A node cut off from the start opens its first B slots, declines the rest
/// at their deadlines, and jumps its cap off the majority's `CapAdvance` once
/// the partition lifts.
#[test]
fn a_partitioned_node_catches_up_by_the_cap_jump() {
    let laggard = NodeId::dummy(NODES - 1);
    let majority = (0..NODES - 1).map(NodeId::dummy);
    // the first announcement the laggard can hear is the one for cap 6, sent
    // when slot 5 finalizes at 700
    let partition = Time(0)..time(680);
    let network = reliable().partition(partition, [[laggard]]);

    let mut swarm = chorus_swarm(network);
    swarm.run_until(deadline(9) + millis(2 * LATENCY));

    // the three connected nodes keep the fast path throughout
    for node_id in majority {
        expect_finalized(&swarm, node_id, 0..=9);
        expect_finalized_at(
            &swarm,
            node_id,
            (0..=9).map(|slot| deadline(slot) + millis(2 * LATENCY)),
        );
    }

    // the gate stopped at B slots past the empty prefix
    let opened = swarm.log().get_opened(laggard);
    let first: Vec<_> = opened.iter().take(4).copied().collect();
    assert_eq!(
        first,
        (0..4)
            .map(|slot| (start(slot), Slot(slot)))
            .collect::<Vec<_>>()
    );

    // Slot 5, declined at 600, finalizes empty from the majority's
    // certificate before the jump arrives; the jump closes everything
    // below 6, and the laggard runs in lockstep from there.
    let finalized = swarm.log().get_finalized(laggard);
    let expected: Vec<_> = [(750, 5)]
        .into_iter()
        .map(|(at, slot)| (Timestamp::from_millis(at), Slot(slot)))
        .chain((6..=9).map(|slot| (deadline(slot) + millis(2 * LATENCY), Slot(slot))))
        .collect();
    assert_eq!(finalized, expected);

    // slot 6, declined at its deadline, is opened by the jump, late
    let opened_after_jump: Vec<_> = opened.iter().skip(4).copied().collect();
    assert_eq!(opened_after_jump[0], (Timestamp::from_millis(750), Slot(6)));
}

// Per-node record of the finalized entries: (node, slot) -> entries by lane.
type EntriesLog = Arc<Mutex<BTreeMap<(NodeId, Slot), Vec<Entry>>>>;

// Chorus with proposers: round robin, one lane, slot s proposed by
// validator s mod NODES.
fn proposer_swarm(
    network: Network<NodeId, ChorusSimMessage>,
) -> (CadenceSwarm<Chorus, GateConductor>, EntriesLog) {
    let config = ProposerScheduleConfig {
        concurrent_proposers: 1,
        observation_cutoff: 0,
        rotation_slack: 1,
        slots_per_epoch: 1_000, // never crossed in this test
    };
    let validators = ValidatorData::dummy(NODES);
    let algorithm = RoundRobinLeaderSchedule::new(&config);
    let election = RotatingProposerSchedule::new(config, algorithm, &validators).unwrap();
    let epoch_handle = EpochHandle::new(validators, election);

    let entries: EntriesLog = Arc::default();
    let mut builder = CadenceSwarmBuilder::<Chorus, _>::new();
    builder.set_network(network);
    for i in 0..NODES {
        let id = NodeId::dummy(i);
        let header_auth = header_auth();
        let da = MockDa::new(id, epoch_handle.clone(), header_auth.clone());
        let slot_config = ChorusConfig {
            delta: millis(DELTA),
            credential: NodeCredential::dummy(i),
            header_auth,
        };
        let planner = FixedLeadPlanner::new(
            id,
            epoch_handle.clone(),
            FixedLeadConfig {
                lead: millis(SEAL_LEAD),
                min_lead: millis(SEAL_LEAD / 2),
                observation_cutoff: 0,
            },
        );
        let log = entries.clone();
        let observer = move |_now: Timestamp, slot: Slot, data: &SlotFinalization| {
            let entries = data
                .pids()
                .into_iter()
                .map(|pid| pid.map_or(Entry::Negative, Entry::Positive));
            let previous = log
                .lock()
                .expect("entries log poisoned")
                .insert((id, slot), entries.collect());
            assert!(previous.is_none(), "slot finalized twice");
        };
        builder.add_proposer_node(
            id,
            conductor(&epoch_handle),
            slot_config,
            epoch_handle.clone(),
            planner,
            da,
            observer,
        );
    }
    (builder.build(), entries)
}

// the most slots opened and not finalized at any moment
fn max_open(swarm: &CadenceSwarm<Chorus, GateConductor>, node: NodeId) -> usize {
    let mut open = BTreeSet::new();
    let mut max = 0;
    for (_, slot, event) in swarm.log().get_history(node) {
        match event {
            LogEvent::Opened => open.insert(slot),
            LogEvent::Finalized => open.remove(&slot),
        };
        max = max.max(open.len());
    }
    max
}

/// No message gets through between 330 and GST = 1030; whatever is sent in
/// between arrives at 1080. The gate stops at B slots past the completed
/// prefix, every node declines the slots after them at their deadlines, and
/// after GST the declined slots finalize empty while the schedule carries on
/// with proposals.
#[test]
fn a_global_stall_is_declined_and_finalizes_empty() {
    let stall = Episode {
        window: Timestamp::from_millis(330)..Timestamp::from_millis(1030),
        scope: Scope::All,
        effect: Effect::Delay,
    };
    let latency = Latency::Constant(millis(LATENCY).as_duration());
    let network = PartialSync::new(latency).episode(stall).into_network();
    let (mut swarm, entries) = proposer_swarm(network);
    swarm.run_until(deadline(16) + millis(2 * LATENCY));

    let entries = entries.lock().expect("entries log poisoned");
    let positive = |entries: &Vec<Entry>| entries.iter().any(|e| matches!(e, Entry::Positive(_)));
    for node in (0..NODES).map(NodeId::dummy) {
        // no gaps: every slot finalizes, in the end
        let mut finalized = swarm.log().get_finalized_slots(node);
        finalized.sort();
        assert_eq!(
            finalized,
            (0..=16).map(Slot).collect::<Vec<_>>(),
            "{node:?}"
        );

        // Slots 6 to 10 had their deadline while the gate waited on slot 2:
        // declined, not opened before the deadline.
        let opened = swarm.log().get_opened(node);
        for slot in 6..=10 {
            let early = opened
                .iter()
                .any(|(at, s)| s.get() == slot && *at < deadline(slot));
            assert!(!early, "{node:?} opened {slot} before its deadline");
        }
        assert!(max_open(&swarm, node) <= CONCURRENCY.get() as usize);

        // Slot 2 was sealed and voted on before the stall. Slots 3 to 5 were
        // sealed during it, so only their proposers had the proposal at the
        // deadline; slots 6 to 10 were declined by everyone.
        assert!(positive(&entries[&(node, Slot(2))]));
        for slot in 3..=10 {
            let entries = &entries[&(node, Slot(slot))];
            assert!(!positive(entries), "{node:?}: slot {slot} not empty");
        }
        // the schedule carries on with proposals
        for slot in 12..=16 {
            assert!(
                positive(&entries[&(node, Slot(slot))]),
                "{node:?}: slot {slot} empty"
            );
        }
    }
}
