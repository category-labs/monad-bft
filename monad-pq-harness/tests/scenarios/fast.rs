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

use monad_pq_harness::prelude::*;

scenario! {
    fn four_validators_commit_every_slot_on_the_fast_path() {
        Scenario::new(Question::Protocol, 4)
            .seed(0xFA57)
            .slots(48)
            .scheme(Scheme::D33LeanSig)
            .sim_check(|swarm, needs| {
                let horizon = Slot(needs.slots);
                assert_committed_on(swarm, horizon, CommitPath::Fast);
                assert_blocks_agree(swarm, horizon);
            })
    }
}
