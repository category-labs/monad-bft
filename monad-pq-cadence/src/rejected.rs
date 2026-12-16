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

//! The memory of failed signature checks. deviation(F-dedup-first): a
//! message that fails its check takes no seat, so its sender, or anyone
//! under its id, could have the same message verified again and again. The
//! failures are remembered, up to a capacity, the oldest forgotten when
//! full: the newest failures always count. The memory decides whether a
//! check is made, never what it returns.

use std::collections::{BTreeSet, VecDeque};

use monad_pq_api::ValidatorIndex;

use crate::message::CadenceWireMsg;

pub(crate) struct FailedChecks {
    capacity: usize,
    digests: BTreeSet<[u8; 32]>,
    // in the order of insertion: the front is forgotten first
    order: VecDeque<[u8; 32]>,
}

// Names (sender, message). A cryptographic digest and not a keyed 64-bit
// one: a collision would reject a valid message.
pub(crate) fn check_digest(sender: ValidatorIndex, message: &CadenceWireMsg) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&(sender.get() as u64).to_le_bytes());
    hasher.update(&alloy_rlp::encode(message));
    hasher.finalize().into()
}

impl FailedChecks {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            digests: BTreeSet::new(),
            order: VecDeque::new(),
        }
    }

    pub(crate) fn contains(&self, digest: &[u8; 32]) -> bool {
        self.digests.contains(digest)
    }

    pub(crate) fn insert(&mut self, digest: [u8; 32]) {
        if self.capacity == 0 || !self.digests.insert(digest) {
            return;
        }
        self.order.push_back(digest);
        if self.order.len() > self.capacity
            && let Some(oldest) = self.order.pop_front()
        {
            self.digests.remove(&oldest);
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.digests.len()
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.digests.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(i: u8) -> [u8; 32] {
        [i; 32]
    }

    #[test]
    fn the_oldest_failure_is_forgotten_when_full() {
        let mut checks = FailedChecks::new(3);
        for i in 0..3 {
            checks.insert(digest(i));
        }
        checks.insert(digest(1));
        assert_eq!(checks.len(), 3, "a known failure again changes nothing");
        checks.insert(digest(3));
        assert_eq!(checks.len(), 3);
        assert!(!checks.contains(&digest(0)));
        assert!((1..4).all(|i| checks.contains(&digest(i))));
        checks.insert(digest(0));
        assert!(!checks.contains(&digest(1)) && checks.contains(&digest(0)));
    }
}
