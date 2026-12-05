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

mod helper;

use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    sync::{Arc, Mutex},
};

use cadence::{
    CadenceOutput,
    conductor::{GateConductor, GateConfig},
    slot::dummy::{DummySlotConsensus, DummySlotConsensusConfig},
};
use helper::expect_finalized_at;
use monad_mcp_cadence::stub as cadence;
use monad_mcp_cadence_sim::CadenceSwarmBuilder;
use monad_mcp_common::{
    Slot, SlotDeadline, SlotLifecycle, TimestampDelta,
    stub::{NodeId, ValidatorData},
};
use monad_mcp_epoch::stub::{EpochHandle, election::FixedProposerSchedule};

const LAG_THRESHOLD: NonZeroU64 = NonZeroU64::new(10).unwrap(); // slots behind that trigger a cap jump
// B: enough that steady state never waits on completion
const CONCURRENCY: NonZeroU64 = NonZeroU64::new(8).unwrap();
// start(s) = D_s − OPEN_LEAD
const OPEN_LEAD: TimestampDelta = TimestampDelta::from_millis(100);
const SLOT_INTERVAL: TimestampDelta = TimestampDelta::from_millis(100);
const GENESIS_DEADLINE: SlotDeadline = SlotDeadline::from_millis(100);

type Conductor = GateConductor;

// the dummy slot consensus reads no proposer, so any election serves
fn epoch_handle(num_validators: u64) -> EpochHandle {
    let election = FixedProposerSchedule::new(vec![NodeId::dummy(0)]);
    EpochHandle::new(ValidatorData::dummy(num_validators), election)
}

fn conductor(epoch_handle: &EpochHandle) -> Conductor {
    let config = GateConfig::new(
        GENESIS_DEADLINE,
        SLOT_INTERVAL,
        OPEN_LEAD,
        CONCURRENCY,
        LAG_THRESHOLD,
    )
    .unwrap();
    GateConductor::genesis(config, epoch_handle.clone())
}

fn add_dummy_node(
    builder: &mut CadenceSwarmBuilder<DummySlotConsensus, Conductor>,
    id: NodeId,
    quorum: usize,
    epoch_handle: &EpochHandle,
) {
    let config = DummySlotConsensusConfig {
        quorum,
        key: Arc::new(id.keypair()),
    };
    builder.add_node(id, conductor(epoch_handle), config, epoch_handle.clone());
}

#[test]
fn all_slots_finalize_on_schedule() {
    const NODES: usize = 3;
    const LATENCY: TimestampDelta = TimestampDelta::from_millis(200);

    let mut builder = CadenceSwarmBuilder::new();
    builder.set_latency(LATENCY.as_duration());

    let epoch_handle = epoch_handle(NODES as u64);
    for i in 0..NODES {
        add_dummy_node(&mut builder, NodeId::dummy(i as u64), NODES, &epoch_handle);
    }

    let deadline_of_slot = |s: u64| {
        GENESIS_DEADLINE
            .checked_add_deltas(SLOT_INTERVAL, s)
            .unwrap()
    };

    let mut swarm = builder.build();
    swarm.run_until(deadline_of_slot(3) + LATENCY);

    for i in 0..NODES {
        let node_id = NodeId::dummy(i as u64);

        expect_finalized_at(
            &swarm,
            node_id,
            [
                deadline_of_slot(0) + LATENCY,
                deadline_of_slot(1) + LATENCY,
                deadline_of_slot(2) + LATENCY,
                deadline_of_slot(3) + LATENCY,
            ],
        );
    }
}

// the slots a node opened and finalized
type Seen = (Vec<Slot>, Vec<Slot>);

#[test]
fn observers_see_every_local_output() {
    const NODES: usize = 3;
    const LATENCY: TimestampDelta = TimestampDelta::from_millis(200);

    let mut builder = CadenceSwarmBuilder::new();
    builder.set_latency(LATENCY.as_duration());
    let seen: Arc<Mutex<BTreeMap<NodeId, Seen>>> = Arc::default();
    let observed = seen.clone();
    builder.observe_outputs(move |id| {
        let seen = observed.clone();
        Box::new(move |_, output| {
            let mut seen = seen.lock().unwrap();
            let (opened, finalized) = seen.entry(id).or_default();
            match output {
                CadenceOutput::Lifecycle(SlotLifecycle::Opened { slot, .. }) => opened.push(*slot),
                CadenceOutput::Finalized(slot, _) => finalized.push(*slot),
                _ => {}
            }
        })
    });

    let epoch_handle = epoch_handle(NODES as u64);
    for i in 0..NODES {
        add_dummy_node(&mut builder, NodeId::dummy(i as u64), NODES, &epoch_handle);
    }
    let mut swarm = builder.build();
    swarm.run_until(
        GENESIS_DEADLINE
            .checked_add_deltas(SLOT_INTERVAL, 3)
            .unwrap()
            + LATENCY,
    );

    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), NODES);
    for i in 0..NODES {
        let node_id = NodeId::dummy(i as u64);
        let (opened, finalized) = &seen[&node_id];
        // the built-in log still records the finalizations
        assert_eq!(finalized, &swarm.log().get_finalized_slots(node_id));
        assert_eq!(finalized, &(0..4).map(Slot).collect::<Vec<_>>());
        assert!(finalized.iter().all(|slot| opened.contains(slot)));
    }
}
