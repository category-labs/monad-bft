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
//! Signature checks without repeated work: a message equal to the one this
//! validator signed itself (its own broadcast looped back) needs no check,
//! and a message whose check failed is remembered, so a re-sent invalid
//! message is rejected without verifying it again.

use std::{
    collections::{HashSet, VecDeque},
    hash::{BuildHasher, Hash, RandomState},
};

use crate::{
    schedule::message::{RangeKind, SignedRange},
    sig::{PqVerifier, Signed, SignedBody},
    types::{NodeId, Slot},
};

/// The failed checks remembered per slot; past it, the oldest is forgotten.
pub(crate) const MAX_REJECTED: usize = 256;

/// A bounded memory of failed signature checks, by a digest of what was
/// checked under a per-instance random key, so no one can aim a collision
/// at a valid message (a collision can only reject, never accept).
pub(crate) struct RejectedChecks {
    hasher: RandomState,
    rejected: HashSet<u64>,
    order: VecDeque<u64>,
    capacity: usize,
}

impl RejectedChecks {
    pub fn new(capacity: usize) -> Self {
        Self {
            hasher: RandomState::new(),
            rejected: HashSet::new(),
            order: VecDeque::new(),
            capacity,
        }
    }

    /// `verify()` unless `key` failed before; a failure is remembered.
    pub fn check<K: Hash>(&mut self, key: K, verify: impl FnOnce() -> bool) -> bool {
        let digest = self.hasher.hash_one(key);
        if self.rejected.contains(&digest) {
            return false;
        }
        let valid = verify();
        if !valid && self.rejected.insert(digest) {
            self.order.push_back(digest);
            if self.order.len() > self.capacity
                && let Some(oldest) = self.order.pop_front()
            {
                self.rejected.remove(&oldest);
            }
        }
        valid
    }
}

pub(crate) struct SignatureChecks {
    rejected: RejectedChecks,
}

impl Default for SignatureChecks {
    fn default() -> Self {
        Self {
            rejected: RejectedChecks::new(MAX_REJECTED),
        }
    }
}

impl SignatureChecks {
    /// Whether `message` carries `sender`'s valid signature for `slot`.
    /// `own` is this validator's own signed message of the kind, if any.
    pub fn check<B: SignedBody + Hash + Eq>(
        &mut self,
        slot: Slot,
        me: NodeId,
        sender: NodeId,
        message: &Signed<B>,
        own: Option<&Signed<B>>,
        verifier: &dyn PqVerifier,
    ) -> bool {
        if sender == me && own == Some(message) {
            return true;
        }
        (self.rejected).check((sender, message), || message.verify(slot, sender, verifier))
    }

    /// Whether `range` carries `sender`'s valid signature.
    pub fn check_range<K: RangeKind + Hash>(
        &mut self,
        sender: NodeId,
        range: &SignedRange<K>,
        verifier: &dyn PqVerifier,
    ) -> bool {
        (self.rejected).check((sender, range), || range.verify(sender, verifier))
    }
}
