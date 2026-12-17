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

use monad_pq_api::{CommitPath, Slot};
use monad_pq_harness::{
    runner::{Scenario, run},
    sim::{
        SimNode, assert_blocks_agree, assert_committed_on, end_of, parallel_from_env, reliable,
        start_swarm, validator,
    },
};

const SEED: u64 = 0xFA57;
const SLOTS: u64 = 48;
const VALIDATORS: u64 = 4;

#[test]
fn four_validators_commit_every_slot_on_the_fast_path() {
    run(Scenario::sim(VALIDATORS, || {
        let nodes: Vec<SimNode> = (0..VALIDATORS)
            .map(|id| validator(SEED, id, VALIDATORS))
            .collect();
        let mut swarm = start_swarm(SEED, reliable(), nodes, parallel_from_env());
        swarm.run_until_time(end_of(SLOTS));
        assert_committed_on(&swarm, Slot(SLOTS), CommitPath::Fast);
        assert_blocks_agree(&swarm, Slot(SLOTS));
    }));
}
