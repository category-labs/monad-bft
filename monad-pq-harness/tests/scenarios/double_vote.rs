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

//! A judged double voter: the no-equivocation oracle must see it.

use monad_pq_harness::prelude::*;

pub(crate) fn double_voter() -> Scenario {
    Scenario::new(Question::Protocol, 4)
        .seed(0xD0B1)
        .slots(40)
        .scheme(Scheme::D33Secp)
        .double_vote(1, Slot(10))
        .outcome(Outcome::ExpectViolation(Some(Safety::NoEquivocation)))
}

scenario! {
    fn a_double_voter_fires_no_equivocation() {
        double_voter()
    }
}
