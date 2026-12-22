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

//! The pins of a slot: the proposals DA was asked to decode, and from whom.
//! A pin only adds to the earlier ones, so a lane can hold several.

use monad_pq_api::{ChorusDACommand, Lane, ProposalId, ValidatorSet};

#[derive(Default)]
pub(super) struct Pins {
    sent: Vec<(Lane, ProposalId, ValidatorSet)>,
}

impl Pins {
    // None if DA knows the proposal and all of these holders already
    pub fn pin(
        &mut self,
        lane: Lane,
        pid: ProposalId,
        holders: ValidatorSet,
    ) -> Option<ChorusDACommand> {
        let mut sent = self.sent.iter_mut();
        let holders = match sent.find(|(j, pinned, _)| (*j, *pinned) == (lane, pid)) {
            Some((_, _, known)) if holders.is_subset(known) => return None,
            Some((_, _, known)) => {
                known.union_with(&holders);
                *known
            }
            None => {
                self.sent.push((lane, pid, holders));
                holders
            }
        };
        let j = lane;
        Some(ChorusDACommand::Pin { j, pid, holders })
    }
}

#[cfg(test)]
mod tests {
    use monad_pq_api::ValidatorIndex;
    use monad_pq_test_util::pid;

    use super::*;

    fn set(ids: &[usize]) -> ValidatorSet {
        let ids = ids.iter().copied();
        ids.map(ValidatorIndex::new_unchecked).collect()
    }

    #[test]
    fn a_pin_is_sent_again_only_with_new_holders() {
        let (j, other) = (Lane::new_unchecked(0), Lane::new_unchecked(1));
        let pin = |j, pid, holders| Some(ChorusDACommand::Pin { j, pid, holders });
        let (a, b) = (pid(1), pid(2));
        let mut pins = Pins::default();
        // the own root is pinned before anyone else names it
        assert_eq!(pins.pin(j, a, set(&[])), pin(j, a, set(&[])));
        assert_eq!(pins.pin(j, a, set(&[])), None);
        assert_eq!(pins.pin(j, a, set(&[1])), pin(j, a, set(&[1])));
        assert_eq!(pins.pin(j, a, set(&[2])), pin(j, a, set(&[1, 2])));
        assert_eq!(pins.pin(j, a, set(&[1])), None);
        assert_eq!(pins.pin(j, b, set(&[1])), pin(j, b, set(&[1])));
        assert_eq!(pins.pin(other, a, set(&[1])), pin(other, a, set(&[1])));
    }
}
