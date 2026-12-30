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

use std::collections::BTreeSet;

use monad_pq_api::{NodeId, Timestamp, TimestampDelta};
use rand::seq::SliceRandom as _;
use rand_chacha::ChaCha8Rng;

// One thing asked of the holders, one holder at a time: a metablock pull, a
// proposal request or a state download. It ends when no holder is left that
// has not failed, and the next one starts afresh.
#[derive(Default)]
pub(crate) struct Asking {
    // the holder asked, and when; None: no request is open
    open: Option<(NodeId, Timestamp)>,
    failed: BTreeSet<NodeId>,
}

impl Asking {
    // a random holder that has not failed
    pub(crate) fn choose(&self, holders: &[NodeId], rng: &mut ChaCha8Rng) -> Option<NodeId> {
        let fresh: Vec<NodeId> = holders
            .iter()
            .filter(|holder| !self.failed.contains(holder))
            .copied()
            .collect();
        fresh.choose(rng).copied()
    }

    pub(crate) fn ask(&mut self, holder: NodeId, now: Timestamp) {
        self.open = Some((holder, now));
    }

    pub(crate) fn is_open(&self) -> bool {
        self.open.is_some()
    }

    pub(crate) fn is_open_to(&self, node: &NodeId) -> bool {
        self.open.is_some_and(|(asked, _)| asked == *node)
    }

    // a validator that no longer holds what it was asked does not answer
    pub(crate) fn fail_unless_holder(&mut self, holds: impl FnOnce(&NodeId) -> bool) {
        let Some((asked, _)) = self.open else {
            return;
        };
        if !holds(&asked) {
            self.fail(asked);
        }
    }

    // a wrong answer, or none within the timeout
    pub(crate) fn fail(&mut self, holder: NodeId) {
        self.failed.insert(holder);
        if self.is_open_to(&holder) {
            self.open = None;
        }
    }

    pub(crate) fn due(&self, timeout: TimestampDelta) -> Option<Timestamp> {
        let (_, asked_at) = self.open?;
        Some(asked_at + timeout)
    }

    pub(crate) fn expire(&mut self, now: Timestamp, timeout: TimestampDelta) {
        let Some((holder, asked_at)) = self.open else {
            return;
        };
        if now >= asked_at + timeout {
            self.fail(holder);
        }
    }
}
