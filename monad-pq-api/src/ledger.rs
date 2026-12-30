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

use alloy_rlp::{RlpDecodable, RlpEncodable};

use crate::{
    Slot,
    chain_sync::{BlockEntry, ChainHash},
};

// deviation(F-ledger-translates): Translation is part of the Ledger
pub enum LedgerInput {
    // from Chain Sync
    BlockEntry(BlockEntry),
    // from State Sync: applied and reported only if ahead of the executed cap
    ApplyState(ExecStateData),
}

pub enum LedgerOutput {
    Executed(ExecState),
}

#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default, RlpEncodable, RlpDecodable,
)]
pub struct StateRoot(pub [u8; 32]);

// deviation(F-execstate-cap): `slot` is the last executed slot (inclusive),
// chain_hash is R_slot; before slot 0 executes there is no ExecState.
#[derive(Clone, Copy, PartialEq, Eq, Debug, RlpEncodable, RlpDecodable)]
pub struct ExecState {
    pub slot: Slot,
    pub state_root: StateRoot,
    pub chain_hash: ChainHash,
}

impl ExecState {
    // the slots executed, slot + 1: the cap of CapAgreed/ExecAgreed
    pub fn executed(&self) -> u64 {
        self.slot.get().saturating_add(1)
    }
}

// placeholder: the trivial execution's whole state is its root, so a state
// copy is the ExecState itself
#[derive(Clone, PartialEq, Eq, Debug, RlpEncodable, RlpDecodable)]
pub struct ExecStateData {
    pub state: ExecState,
}
