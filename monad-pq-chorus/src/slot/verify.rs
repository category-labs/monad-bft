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
//! Signature checks of a slot's votes and path votes without repeated work:
//! a message equal to the one this validator signed itself (its own
//! broadcast looped back) needs no check, and a message whose check failed
//! is remembered, so a re-sent invalid message is rejected without
//! verifying it again.

use std::{
    collections::HashSet,
    hash::{BuildHasher, Hash, RandomState},
};

use crate::{
    sig::{PqVerifier, Signed, SignedBody},
    types::{NodeId, Slot},
};

/// The failed checks remembered per slot; past it, failures are checked
/// again each time (and still rejected).
pub(crate) const MAX_REJECTED: usize = 256;

pub(crate) struct SignatureChecks {
    // digests of (sender, message) under a per-instance random key, so no
    // one can aim a collision at a valid message
    hasher: RandomState,
    rejected: HashSet<u64>,
}

impl Default for SignatureChecks {
    fn default() -> Self {
        Self {
            hasher: RandomState::new(),
            rejected: HashSet::new(),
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
        let digest = self.hasher.hash_one((sender, message));
        if self.rejected.contains(&digest) {
            return false;
        }
        let valid = message.verify(slot, sender, verifier);
        if !valid && self.rejected.len() < MAX_REJECTED {
            self.rejected.insert(digest);
        }
        valid
    }
}
