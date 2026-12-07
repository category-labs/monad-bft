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

//! The simulated network repeats a node's messages as their qos asks: a
//! message lost once arrives with a repeat, the repeats of a slot end when
//! it commits locally and those of a certificate when the cap passes it.

use std::{
    num::NonZeroU64,
    sync::{Arc, Mutex},
    time::Duration,
};

use cadence::{
    CadenceMessage,
    conductor::{CadenceConductor, ConductorConfig, acs::nop::NopAcs},
    slot::{
        chorus::{Chorus, ChorusConfig},
        dummy::{DummySlotConsensus, DummySlotConsensusConfig},
    },
};
use monad_mcp_cadence::stub as cadence;
use monad_mcp_cadence_sim::{CadenceSwarm, CadenceSwarmBuilder, RepeatConfig, Silent, SimMessage};
use monad_mcp_common::{
    Slot, SlotScoped, Timestamp, TimestampDelta,
    stub::{NodeCredential, NodeId, ValidatorData},
};
use monad_mcp_epoch::stub::{
    EpochHandle,
    election::{CreditLotterySchedule, ProposerScheduleConfig, RotatingProposerSchedule},
};
use monad_sim::Time;
use monad_sim_swarm::Network;

const NODES: u64 = 4;
const SLOTS_PER_WINDOW: NonZeroU64 = NonZeroU64::new(4).unwrap();
const LAG_THRESHOLD: NonZeroU64 = SLOTS_PER_WINDOW;
const SYNC_BOUNDARY_SLOTS: NonZeroU64 = NonZeroU64::new(2).unwrap();
const SLOT_INTERVAL: u64 = 100;
const LATENCY: u64 = 50;
const DELTA: u64 = 100;
const GENESIS_DEADLINE: Timestamp = Timestamp::from_millis(100);
// short against the production 5 s, so a test spans few slots
const INTERVAL: TimestampDelta = TimestampDelta::from_millis(200);

type Conductor = CadenceConductor<NopAcs<monad_mcp_common::SlotDeadline>>;

fn conductor(epoch_handle: &EpochHandle) -> Conductor {
    let config = ConductorConfig::new(
        SLOTS_PER_WINDOW,
        SYNC_BOUNDARY_SLOTS,
        TimestampDelta::from_millis(SLOT_INTERVAL),
        GENESIS_DEADLINE,
        LAG_THRESHOLD,
    )
    .unwrap();
    Conductor::genesis(config, epoch_handle.clone(), ()).unwrap()
}

fn slot_deadline(slot: u64) -> Timestamp {
    GENESIS_DEADLINE
        .checked_add_deltas(TimestampDelta::from_millis(SLOT_INTERVAL), slot)
        .unwrap()
}

fn epoch_handle() -> EpochHandle {
    let validators = ValidatorData::dummy(NODES);
    let config = ProposerScheduleConfig {
        concurrent_proposers: 1,
        observation_cutoff: 0,
        rotation_slack: 1,
        slots_per_epoch: 1_000,
    };
    let algorithm = CreditLotterySchedule::recommended(&config, 0xC0FFEE);
    let election = RotatingProposerSchedule::new(config, algorithm, &validators).unwrap();
    EpochHandle::new(validators, election)
}

fn repeats(certificate_retention: u64) -> RepeatConfig {
    RepeatConfig {
        interval: INTERVAL,
        certificate_retention,
    }
}

fn latency() -> Duration {
    TimestampDelta::from_millis(LATENCY).as_duration()
}

type DummySwarm = CadenceSwarm<DummySlotConsensus, Conductor>;
type DummyMsg = SimMessage<cadence::CadenceWireMsg<DummySlotConsensus, Conductor>>;

// every node needs every vote, so a lost vote stalls its recipient
fn dummy_swarm(network: Network<NodeId, DummyMsg>, repeat: Option<RepeatConfig>) -> DummySwarm {
    dummy_swarm_with(network, repeat, |_| ())
}

fn dummy_swarm_with(
    network: Network<NodeId, DummyMsg>,
    repeat: Option<RepeatConfig>,
    configure: impl FnOnce(&mut CadenceSwarmBuilder<DummySlotConsensus, Conductor>),
) -> DummySwarm {
    let mut builder = CadenceSwarmBuilder::<DummySlotConsensus, _>::new();
    builder.set_network(network);
    configure(&mut builder);
    if let Some(config) = repeat {
        builder.set_repeats(config);
    }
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
    builder.build()
}

// drops the first slot-0 vote between nodes 0 and 1, both ways
fn lose_first_slot0_votes_between_0_and_1() -> Network<NodeId, DummyMsg> {
    let pair = [NodeId::dummy(0), NodeId::dummy(1)];
    let dropped = Mutex::new(Vec::new());
    Network::reliable(latency()).drop_if(move |link, message: &DummyMsg| {
        let SimMessage::Cadence(CadenceMessage::Slot(vote)) = message else {
            return false;
        };
        let crosses = pair.contains(&link.from) && pair.contains(&link.to) && link.from != link.to;
        if !crosses || vote.slot() != Slot(0) {
            return false;
        }
        let mut dropped = dropped.lock().unwrap();
        if dropped.contains(&link.from) {
            return false;
        }
        dropped.push(link.from);
        true
    })
}

fn finalized_at(swarm: &DummySwarm, node: u64, slot: u64) -> Option<Timestamp> {
    let log = swarm.log();
    let id = NodeId::dummy(node);
    let slots = log.get_finalized_slots(id);
    let times = log.get_finalization_times(id);
    slots
        .iter()
        .position(|s| *s == Slot(slot))
        .map(|position| times[position])
}

#[test]
fn a_vote_lost_once_arrives_with_a_repeat() {
    let mut swarm = dummy_swarm(lose_first_slot0_votes_between_0_and_1(), Some(repeats(2)));
    swarm.run_until(Timestamp::from_millis(1_000));

    // the others hear all four votes at once
    for node in [2, 3] {
        let on_time = slot_deadline(0) + TimestampDelta::from_millis(LATENCY);
        assert_eq!(finalized_at(&swarm, node, 0), Some(on_time));
    }
    // 0 and 1 stay undecided, so each repeats its vote one interval after
    // its deadline, and the repeat arrives one latency later
    for node in [0, 1] {
        let repeated = slot_deadline(0) + INTERVAL + TimestampDelta::from_millis(LATENCY);
        assert_eq!(finalized_at(&swarm, node, 0), Some(repeated));
    }
}

#[test]
fn without_repeats_a_lost_vote_stays_lost() {
    let mut swarm = dummy_swarm(lose_first_slot0_votes_between_0_and_1(), None);
    swarm.run_until(Timestamp::from_millis(1_000));

    for node in [0, 1] {
        assert_eq!(finalized_at(&swarm, node, 0), None);
    }
    let status = swarm
        .swarm()
        .with_node(&NodeId::dummy(0), |node| node.repeat_status());
    assert_eq!(status, None);
}

#[test]
fn a_byzantine_nodes_repeats_pass_through_its_behaviour() {
    // node 0 falls silent right after its slot-0 vote: its repeat of the
    // vote 1 lost is silenced too, so 1 never hears it
    let silent_after = slot_deadline(0) + TimestampDelta::from_millis(1);
    let mut swarm = dummy_swarm_with(
        lose_first_slot0_votes_between_0_and_1(),
        Some(repeats(2)),
        |builder| builder.set_behaviour(NodeId::dummy(0), Silent::after(silent_after)),
    );
    swarm.run_until(Timestamp::from_millis(1_000));

    assert_eq!(finalized_at(&swarm, 1, 0), None);
    // node 0 itself still hears 1's repeat
    let repeated = slot_deadline(0) + INTERVAL + TimestampDelta::from_millis(LATENCY);
    assert_eq!(finalized_at(&swarm, 0, 0), Some(repeated));
}

#[test]
fn the_repeats_of_a_slot_end_when_it_commits() {
    let mut swarm = dummy_swarm(lose_first_slot0_votes_between_0_and_1(), Some(repeats(2)));
    swarm.run_until(Timestamp::from_millis(1_000));

    for node in 0..NODES {
        let id = NodeId::dummy(node);
        let finalized = swarm.log().get_finalized_slots(id);
        let status = swarm
            .swarm()
            .with_node(&id, |node| node.repeat_status())
            .expect("repeats are on");
        // the dummy slot consensus has no certificate
        assert!(status.certified.is_empty());
        for slot in &status.undecided {
            assert!(
                !finalized.contains(slot),
                "{id:?} repeats committed {slot:?}"
            );
        }
    }
    // only 0 and 1 repeated, their slot-0 vote to the other three
    let sent = |node| {
        let id = NodeId::dummy(node);
        let status = swarm.swarm().with_node(&id, |node| node.repeat_status());
        status.expect("repeats are on").sent
    };
    assert_eq!([sent(0), sent(1), sent(2), sent(3)], [3, 3, 0, 0]);
}

type ChorusSwarm = CadenceSwarm<Chorus, Conductor>;
type ChorusMsg = SimMessage<cadence::CadenceWireMsg<Chorus, Conductor>>;

fn chorus_swarm(network: Network<NodeId, ChorusMsg>, repeat: Option<RepeatConfig>) -> ChorusSwarm {
    let mut builder = CadenceSwarmBuilder::<Chorus, _>::new();
    builder.set_network(network);
    if let Some(config) = repeat {
        builder.set_repeats(config);
    }
    let epoch_handle = epoch_handle();
    for i in 0..NODES {
        let config = ChorusConfig {
            delta: TimestampDelta::from_millis(DELTA),
            credential: NodeCredential::dummy(i),
            header_auth: Arc::new(|_, _, _| false),
        };
        let id = NodeId::dummy(i);
        builder.add_node(id, conductor(&epoch_handle), config, epoch_handle.clone());
    }
    builder.build()
}

#[test]
fn a_certificate_is_repeated_until_the_cap_passes_it() {
    const RETENTION: u64 = 2;
    let network = Network::reliable(latency());
    let mut swarm = chorus_swarm(network, Some(repeats(RETENTION)));
    swarm.run_until(Timestamp::from_millis(2_000));

    for node in 0..NODES {
        let id = NodeId::dummy(node);
        let finalized = swarm.log().get_finalized_slots(id);
        let last = finalized.last().expect("slots finalize").0;
        let status = swarm
            .swarm()
            .with_node(&id, |node| node.repeat_status())
            .expect("repeats are on");
        // every finalized slot certified on the fast path; only the most
        // recent ones, which the cap has not passed by the retention, remain
        let oldest = status.certified.first().expect("a recent certificate").0;
        assert!(oldest + RETENTION + SLOTS_PER_WINDOW.get() > last);
        assert!(!status.certified.contains(&Slot(0)));
        for slot in &status.undecided {
            assert!(!finalized.contains(slot));
        }
        assert!(status.sent > 0);
    }
}

/// A node cut off for slots 0 to 2, fewer than the lag threshold, so no cap
/// jump: it finalizes the slots it missed from the repeated certificates
/// once the partition lifts; without repeats it never does.
#[test]
fn a_short_partition_heals_through_repeats() {
    let laggard = NodeId::dummy(NODES - 1);
    let network = || {
        let partition = Time(0) + Duration::from_millis(150)..Time(0) + Duration::from_millis(350);
        Network::reliable(latency()).partition(partition, [[laggard]])
    };
    let end = Timestamp::from_millis(2_000);
    let sorted = |swarm: &ChorusSwarm, node| {
        let mut slots = swarm.log().get_finalized_slots(node);
        slots.sort();
        slots
    };

    let mut without = chorus_swarm(network(), None);
    without.run_until(end);
    let majority = sorted(&without, NodeId::dummy(0));
    let missed = sorted(&without, laggard);
    assert!(!missed.contains(&Slot(0)) && !missed.contains(&Slot(1)));
    assert_eq!(missed, majority[2..]);

    // the production retention keeps the certificates of the missed slots
    // until the laggard is back
    let config = RepeatConfig {
        interval: INTERVAL,
        ..RepeatConfig::default()
    };
    let mut with = chorus_swarm(network(), Some(config));
    with.run_until(end);
    assert_eq!(sorted(&with, laggard), majority);
    assert_eq!(sorted(&with, NodeId::dummy(0)), majority);
}
