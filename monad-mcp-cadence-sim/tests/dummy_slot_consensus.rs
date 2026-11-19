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

use std::{num::NonZeroU64, sync::Arc};

use cadence::{
    conductor::{CadenceConductor, ConductorConfig, acs::nop::NopAcs},
    slot::dummy::{DummySlotConsensus, DummySlotConsensusConfig},
    types::ValidatorData,
};
use helper::expect_finalized_at;
use monad_mcp_cadence::{spec::validator::ValidatorData as _, stub as cadence};
use monad_mcp_cadence_sim::CadenceSwarmBuilder;
use monad_mcp_common::{SlotDeadline, TimestampDelta, stub::NodeId};

const SLOTS_PER_WINDOW: NonZeroU64 = NonZeroU64::new(10).unwrap();
const LAG_THRESHOLD: NonZeroU64 = SLOTS_PER_WINDOW; // one window behind triggers a cap jump
const SYNC_BOUNDARY_SLOTS: NonZeroU64 = NonZeroU64::new(8).unwrap();
const SLOT_INTERVAL: TimestampDelta = TimestampDelta::from_millis(100);
const GENESIS_DEADLINE: SlotDeadline = SlotDeadline::from_millis(100);
const DELTA: TimestampDelta = TimestampDelta::from_millis(200); // conductor latency bound (Delta)

type Conductor = CadenceConductor<NopAcs>;

fn validator_data(n: u64) -> Arc<ValidatorData> {
    Arc::new(ValidatorData::dummy(n))
}

fn conductor(val_data: &Arc<ValidatorData>) -> Conductor {
    let config = ConductorConfig::new(
        SLOTS_PER_WINDOW,
        SYNC_BOUNDARY_SLOTS,
        SLOT_INTERVAL,
        GENESIS_DEADLINE,
        LAG_THRESHOLD,
        DELTA,
    )
    .unwrap();
    let window_length = config.window_length().unwrap();
    CadenceConductor::genesis(config, val_data.clone(), window_length).unwrap()
}

fn add_dummy_node(
    builder: &mut CadenceSwarmBuilder<DummySlotConsensus, Conductor>,
    id: NodeId,
    val_data: &Arc<ValidatorData>,
) {
    let config = DummySlotConsensusConfig {
        quorum: val_data.len(),
    };
    let key = Arc::new(id.keypair());
    builder.add_node(id, conductor(val_data), config, key);
}

#[test]
fn all_slots_finalize_on_schedule() {
    const NODES: usize = 3;
    const LATENCY: TimestampDelta = TimestampDelta::from_millis(200);

    let mut builder = CadenceSwarmBuilder::new();
    builder.set_latency(LATENCY.as_duration());

    let val_data = validator_data(NODES as u64);
    builder.set_validators(val_data.clone());
    for i in 0..NODES {
        add_dummy_node(&mut builder, NodeId::dummy(i as u64), &val_data);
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
