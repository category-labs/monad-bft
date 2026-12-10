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

//! The Epoch component of the Quantum Cadence validator, behind
//! `monad_pq_api::Component`.

use monad_pq_api::{
    Component, EpochHandle, Timestamp,
    epoch::{EpochInput, EpochOutput},
};

/// placeholder: a static validator set. The node builds the one epoch
/// handle; it is sealed once, on the first poll, and never changes.
/// Executed (edge E22) is unused: staking does not exist, deviation(F-epoch-static).
pub struct Epoch {
    handle: EpochHandle,
    sealed: bool,
}

impl Epoch {
    pub fn new(handle: EpochHandle) -> Self {
        Self {
            handle,
            sealed: false,
        }
    }
}

impl Component for Epoch {
    type Input = EpochInput;
    type Output = EpochOutput;
    type PersistK = ();
    type PersistV = ();

    fn handle(&mut self, _now: Timestamp, input: EpochInput) {
        match input {
            EpochInput::Lifecycle(_) | EpochInput::Executed(_) => {}
        }
    }

    fn poll(&mut self) -> Option<EpochOutput> {
        if self.sealed {
            return None;
        }
        self.sealed = true;
        Some(EpochOutput::Sealed(self.handle.clone()))
    }
}

#[cfg(test)]
mod tests {
    use monad_pq_api::{
        Slot,
        chain_sync::ChainHash,
        ledger::{ExecState, StateRoot},
    };
    use monad_pq_test_util::epoch_of;

    use super::*;

    #[test]
    fn the_static_epoch_is_sealed_once() {
        let mut epoch = Epoch::new(epoch_of(4));
        let executed = ExecState {
            slot: Slot(2),
            state_root: StateRoot::default(),
            chain_hash: ChainHash::default(),
        };
        epoch.handle(Timestamp::GENESIS, EpochInput::Executed(executed));
        let Some(EpochOutput::Sealed(handle)) = epoch.poll() else {
            panic!("sealed at start");
        };
        assert!(handle.validators_at(Slot(0)).is_ok());
        assert!(epoch.poll().is_none());
    }
}
