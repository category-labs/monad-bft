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

//! Forged fragments under a proposer's id. The transport
//! keys a partial message by the sender the frame claims and its msg_id, a
//! counter the sender spends once per fragmented message
//! (deviation(F-sender-auth)): an attacker on the path sees the ids and
//! poisons the next ones at the victims before the proposer spends them.
//! Its leanSig signed headers fragment, so they die at the victims.
//!
//! A network adversary may cost liveness, so the runs characterize it;
//! safety is still asserted. The proposer is the claimed sender, not counted
//! toward f.

use monad_pq_harness::prelude::*;

const SEED: u64 = 0xF4A6;
const SLOTS: u64 = 60;
const PROPOSER: u64 = 0;
const VICTIMS: [u64; 3] = [1, 2, 3];
const AHEAD: u64 = 7;
const REFRESH: Duration = Duration::from_millis(50);

fn window() -> std::ops::Range<Offset> {
    Offset::deadline(10)..Offset::deadline(30)
}

pub(crate) fn headers_poisoned(kind: FragmentAttack) -> Scenario {
    Scenario::new(Question::Protocol, 4)
        .seed(SEED)
        .slots(SLOTS)
        .scheme(Scheme::D33LeanSig)
        .outcome(Outcome::Characterize)
        .inject_fragment(kind, PROPOSER, VICTIMS, window(), AHEAD, REFRESH)
}

fn attack(name: &'static str, kind: FragmentAttack) -> Scenario {
    headers_poisoned(kind).sim_check(move |swarm, _| {
        let summary = summarize(name, swarm);
        for victim in VICTIMS.map(NodeId::dummy) {
            let (arrived, reassembled) =
                swarm.with_node(&victim, |node| node.arrivals_from(NodeId::dummy(PROPOSER)));
            assert!(arrived > reassembled, "{victim:?}\n{summary}");
        }
    })
}

scenario! {
    fn conflicting_fragments_kill_the_proposers_signed_headers() {
        attack("fragments conflicting", FragmentAttack::Conflicting)
    }

    fn count_mismatched_fragments_kill_the_proposers_signed_headers() {
        attack("fragments count mismatch", FragmentAttack::CountMismatch)
    }
}
