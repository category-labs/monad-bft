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

use monad_pq_harness::{prelude::*, sim::Mute};

use super::{double_vote::double_voter, inprocess::clean_runtime};

scenario! {
    fn a_clean_run_on_hosted_children_passes_the_floor() {
        clean_runtime().pin(Backend::Udp)
    }

    fn a_muted_node_is_byzantine_on_udp_and_the_rest_pass_the_floor() {
        Scenario::new(Question::Runtime, 4)
            .seed(0x3B17)
            .slots(30)
            .scheme(Scheme::D33Secp)
            .behavior(3, Mute::new)
            .pin(Backend::Udp)
    }

    fn a_double_voter_fires_no_equivocation_on_udp() {
        double_voter().pin(Backend::Udp)
    }
}
